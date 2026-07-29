cmake_minimum_required(VERSION 3.25)
project(lightbytes VERSION 0.0.1 LANGUAGES CXX)

set(CMAKE_CXX_STANDARD 23)
set(CMAKE_CXX_STANDARD_REQUIRED ON)
set(CMAKE_CXX_EXTENSIONS OFF)
set(CMAKE_EXPORT_COMPILE_COMMANDS ON)

if(NOT CMAKE_BUILD_TYPE)
  set(CMAKE_BUILD_TYPE RelWithDebInfo)
endif()

option(LB_BUILD_TESTS "Build unit tests" ON)
option(LB_FUZZ "Build libFuzzer targets (requires clang with -fsanitize=fuzzer)" OFF)
# LB_SANITIZE: "" | address (asan+ubsan) | thread (tsan)
set(LB_SANITIZE "" CACHE STRING "Sanitizer preset: address or thread")

add_compile_options(-Wall -Wextra -Wpedantic)

if(LB_SANITIZE STREQUAL "address")
  add_compile_options(-fsanitize=address,undefined -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=address,undefined)
elseif(LB_SANITIZE STREQUAL "thread")
  add_compile_options(-fsanitize=thread -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=thread)
endif()

if(LB_FUZZ)
  # The parser being fuzzed lives in lb_core, so lb_core is what has to be
  # instrumented — a fuzz target that links an uninstrumented library only finds
  # inputs that segfault outright, not the over-reads ASan exists to catch.
  # fuzzer-no-link adds the coverage instrumentation without libFuzzer's main,
  # which only the fuzz executable wants.
  add_compile_options(-fsanitize=fuzzer-no-link,address,undefined -fno-omit-frame-pointer -g)
  add_link_options(-fsanitize=address,undefined)
endif()

option(LB_STATIC "Fully static link (musl targets)" OFF)
if(LB_STATIC)
  # This has to be decided before any find_package: they cache whichever library
  # file they find first, and one .so anywhere in the link line makes -static fail
  # outright with "attempted static link of dynamic object".
  #
  # That error was long read as Alpine not shipping libpq.a. It does — and so does
  # every other dependency, libz.a merely living in /lib rather than /usr/lib.
  # Nothing needs vendoring; CMake was simply preferring the shared library.
  set(CMAKE_FIND_LIBRARY_SUFFIXES ".a")
  set(OPENSSL_USE_STATIC_LIBS ON)
  set(CURL_USE_STATIC_LIBS ON)
  add_link_options(-static)
endif()

include(FetchContent)
FetchContent_Declare(
  tomlplusplus
  GIT_REPOSITORY https://github.com/marzer/tomlplusplus.git
  GIT_TAG        v3.4.0
)
FetchContent_MakeAvailable(tomlplusplus)

find_package(PostgreSQL REQUIRED)
# zstd: Homebrew keeps it keg-only on macOS, so search its prefix explicitly.
find_package(OpenSSL REQUIRED)
find_package(CURL REQUIRED)
# Control-plane state only (DESIGN §13: "scratch state, non-authoritative
# only"). Not vendored, because the reason to vendor would have been the static
# build and that reason was measured away: Alpine's `sqlite-static` ships
# libsqlite3.a (1.98 MB) and the macOS SDK carries libsqlite3 outright. Taking
# the amalgamation on an untested "the distro probably lacks it" is the exact
# mistake that parked static-musl for a milestone.
find_package(SQLite3 REQUIRED)
# The imported target was renamed: FindSQLite3 defined SQLite::SQLite3 up to
# CMake 3.30 and SQLite3::SQLite3 after, keeping the old spelling as a
# deprecated alias. Alpine 3.20 ships the older module and defines only the
# former; macOS ships the newer and warns on it. Bind whichever exists rather
# than picking one and breaking the other platform's build.
if(TARGET SQLite3::SQLite3)
  set(LB_SQLITE SQLite3::SQLite3)
else()
  set(LB_SQLITE SQLite::SQLite3)
endif()
find_library(ZSTD_LIB zstd REQUIRED HINTS /opt/homebrew/opt/zstd/lib /usr/local/opt/zstd/lib)
find_path(ZSTD_INCLUDE zstd.h REQUIRED HINTS /opt/homebrew/opt/zstd/include /usr/local/opt/zstd/include)

# The dashboard is compiled into the binary (DESIGN §18): no npm, no CDN, no
# "install the web assets" step. The custom command regenerates the header only
# when the HTML actually changes.
set(LB_DASHBOARD_HEADER ${CMAKE_BINARY_DIR}/generated/lb/control/assets.hpp)
add_custom_command(
  OUTPUT ${LB_DASHBOARD_HEADER}
  COMMAND ${CMAKE_COMMAND}
          -DLB_ASSET_IN=${CMAKE_SOURCE_DIR}/src/lb/control/dashboard.html
          -DLB_ASSET_OUT=${LB_DASHBOARD_HEADER}
          -DLB_ASSET_NAME=dashboard.html
          -DLB_ASSET_SYMBOL=kDashboardHtml
          -P ${CMAKE_SOURCE_DIR}/cmake/embed_asset.cmake
  DEPENDS src/lb/control/dashboard.html cmake/embed_asset.cmake
  COMMENT "Embedding dashboard.html"
  VERBATIM
)
add_custom_target(lb_dashboard_asset DEPENDS ${LB_DASHBOARD_HEADER})

add_library(lb_core
  src/lb/check.cpp
  src/lb/config.cpp
  src/lb/control/api.cpp
  src/lb/control/client.cpp
  src/lb/control/serve.cpp
  src/lb/control/store.cpp
  src/lb/control/supervisor.cpp
  src/lb/metrics.cpp
  src/lb/batch.cpp
  src/lb/drain.cpp
  src/lb/format/avro.cpp
  src/lb/iceberg/catalog.cpp
  src/lb/iceberg/metadata.cpp
  src/lb/iceberg/locate.cpp
  src/lb/format/json.cpp
  src/lb/format/parquet.cpp
  src/lb/format/thrift.cpp
  src/lb/heartbeat.cpp
  src/lb/http.cpp
  src/lb/mysql/binlog_stream.cpp
  src/lb/mysql/conn.cpp
  src/lb/mysql/gtid.cpp
  src/lb/mysql_binlog/event.cpp
  src/lb/mysql_binlog/rows.cpp
  src/lb/mysql_binlog/types.cpp
  src/lb/mysql/preflight.cpp
  src/lb/mysql/resync.cpp
  src/lb/mysql/snapshot.cpp
  src/lb/mysql/protocol.cpp
  src/lb/mysql/status.cpp
  src/lb/mysql/source.cpp
  src/lb/pg/conn.cpp
  src/lb/pg/replication.cpp
  src/lb/pipeline.cpp
  src/lb/pivot.cpp
  src/lb/position.cpp
  src/lb/recovery.cpp
  src/lb/recon/canonical.cpp
  src/lb/recon/canonical_local.cpp
  src/lb/recon/compare.cpp
  src/lb/recon/csv.cpp
  src/lb/recon/compat.cpp
  src/lb/recon/endpoint.cpp
  src/lb/recon/endpoint_clickhouse.cpp
  src/lb/recon/diff_writer.cpp
  src/lb/recon/duckdb_api.cpp
  src/lb/recon/endpoint_csv.cpp
  src/lb/recon/endpoint_duckdb.cpp
  src/lb/recon/endpoint_mysql.cpp
  src/lb/recon/endpoint_parquet.cpp
  src/lb/recon/endpoint_postgres.cpp
  src/lb/recon/lag.cpp
  src/lb/recon/local_scan.cpp
  src/lb/recon/metrics.cpp
  src/lb/recon/native_types.cpp
  src/lb/recon/report.cpp
  src/lb/recon/run.cpp
  src/lb/recon/scan.cpp
  src/lb/recon/spill.cpp
  src/lb/recon/schema_diff.cpp
  src/lb/relation.cpp
  src/lb/source/pg_types.cpp
  src/lb/source/postgres.cpp
  src/lb/source/postgres_ops.cpp
  src/lb/resync.cpp
  src/lb/sink/postgres.cpp
  src/lb/sink/sink.cpp
  src/lb/net/http.cpp
  src/lb/net/tcp.cpp
  src/lb/net/tls.cpp
  src/lb/sink/clickhouse.cpp
  src/lb/sink/bigquery.cpp
  src/lb/sink/databricks.cpp
  src/lb/sink/databricks_sql.cpp
  src/lb/sink/bigquery_sql.cpp
  src/lb/sink/gcp_auth.cpp
  src/lb/sink/iceberg.cpp
  src/lb/sink/journal.cpp
  src/lb/sink/jwt.cpp
  src/lb/sink/s3.cpp
  src/lb/sink/s3_client.cpp
  src/lb/sink/sigv4.cpp
  src/lb/sink/snowflake.cpp
  src/lb/sink/snowflake_auth.cpp
  src/lb/setup_source.cpp
  src/lb/snapshot.cpp
  src/lb/status.cpp
  src/lb/pgoutput/frame.cpp
  src/lb/pgoutput/parser.cpp
)
add_dependencies(lb_core lb_dashboard_asset)
target_include_directories(lb_core PUBLIC src ${CMAKE_BINARY_DIR}/generated)
target_link_libraries(lb_core PUBLIC tomlplusplus::tomlplusplus PostgreSQL::PostgreSQL ${ZSTD_LIB} OpenSSL::Crypto OpenSSL::SSL CURL::libcurl ${LB_SQLITE})
if(ZSTD_INCLUDE)
  target_include_directories(lb_core PUBLIC ${ZSTD_INCLUDE})
endif()

if(LB_STATIC)
  # A static archive carries no record of what it needs, so the transitive closure
  # has to come from somewhere. pkg-config knows it exactly: libpq wants pgcommon,
  # pgport and OpenSSL; libcurl on Alpine drags in brotli, nghttp2, c-ares, psl,
  # idn2 and unistring. Hand-listing those is how this breaks the next time a
  # distro rebuilds its curl with a different feature set.
  find_package(PkgConfig REQUIRED)
  pkg_check_modules(LB_PQ REQUIRED libpq)
  pkg_check_modules(LB_CURL REQUIRED libcurl)
  # Appended after the archives above, which is the order a static link needs:
  # dependencies follow the objects that reference them.
  target_link_libraries(lb_core PUBLIC ${LB_PQ_STATIC_LDFLAGS} ${LB_CURL_STATIC_LDFLAGS})
endif()

add_executable(lightbytes src/main.cpp)
target_link_libraries(lightbytes PRIVATE lb_core)

if(LB_BUILD_TESTS)
  enable_testing()
  add_executable(lightbytes_tests
    tests/test_main.cpp
    tests/test_check.cpp
    tests/test_lsn.cpp
    tests/test_error.cpp
    tests/test_metrics.cpp
    tests/test_config.cpp
    tests/test_pgoutput_frame.cpp
    tests/test_pgoutput_parser.cpp
    tests/test_pivot.cpp
    tests/test_sink_dedup.cpp
    tests/test_logical_types.cpp
    tests/test_position.cpp
    tests/test_pipeline_loop.cpp
    tests/test_http.cpp
    tests/test_json.cpp
    tests/test_s3_client.cpp
    tests/test_journal.cpp
    tests/test_s3_sink.cpp
    tests/test_clickhouse.cpp
    tests/test_mysql_protocol.cpp
    tests/test_avro.cpp
    tests/test_iceberg_metadata.cpp
    tests/test_warehouse_sinks.cpp
    tests/test_mysql_assess.cpp
    tests/test_mysql_gtid.cpp
    tests/test_drain.cpp
    tests/test_heartbeat.cpp
    tests/test_resync.cpp
    tests/test_recovery.cpp
    tests/test_parquet.cpp
    tests/test_sigv4.cpp
    tests/test_snowflake.cpp
    tests/test_snowflake_auth.cpp
    tests/test_iceberg_sink.cpp
    tests/test_iceberg_locate.cpp
    tests/test_recon_compat.cpp
    tests/test_recon_native_types.cpp
    tests/test_recon_csv.cpp
    tests/test_recon_diff_writer.cpp
    tests/test_recon_duckdb.cpp
    tests/test_recon_metrics.cpp
    tests/test_recon_lag.cpp
    tests/test_recon_parquet.cpp
    tests/test_recon_scan.cpp
    tests/test_recon_spill.cpp
    tests/test_recon_schema.cpp
    tests/test_control_store.cpp
    tests/test_control_supervisor.cpp
    tests/test_http_server.cpp
    tests/test_control_api.cpp
  )
  target_link_libraries(lightbytes_tests PRIVATE lb_core)
  add_test(NAME unit COMMAND lightbytes_tests)
endif()

if(LB_FUZZ)
  foreach(target pgoutput json mysql_packet avro parquet)
    add_executable(fuzz_${target} fuzz/fuzz_${target}.cpp)
    target_link_libraries(fuzz_${target} PRIVATE lb_core)
    target_compile_options(fuzz_${target} PRIVATE -fsanitize=fuzzer,address,undefined -g)
    target_link_options(fuzz_${target} PRIVATE -fsanitize=fuzzer,address,undefined)
  endforeach()
endif()
