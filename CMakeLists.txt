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
find_library(ZSTD_LIB zstd REQUIRED HINTS /opt/homebrew/opt/zstd/lib /usr/local/opt/zstd/lib)
find_path(ZSTD_INCLUDE zstd.h REQUIRED HINTS /opt/homebrew/opt/zstd/include /usr/local/opt/zstd/include)

add_library(lb_core
  src/lb/check.cpp
  src/lb/config.cpp
  src/lb/metrics.cpp
  src/lb/batch.cpp
  src/lb/drain.cpp
  src/lb/format/parquet.cpp
  src/lb/format/thrift.cpp
  src/lb/heartbeat.cpp
  src/lb/http.cpp
  src/lb/pg/conn.cpp
  src/lb/pg/replication.cpp
  src/lb/pipeline.cpp
  src/lb/pivot.cpp
  src/lb/recovery.cpp
  src/lb/relation.cpp
  src/lb/resync.cpp
  src/lb/sink/postgres.cpp
  src/lb/net/http.cpp
  src/lb/sink/sigv4.cpp
  src/lb/sink/snowflake.cpp
  src/lb/sink/snowflake_auth.cpp
  src/lb/setup_source.cpp
  src/lb/snapshot.cpp
  src/lb/status.cpp
  src/lb/pgoutput/frame.cpp
  src/lb/pgoutput/parser.cpp
)
target_include_directories(lb_core PUBLIC src)
target_link_libraries(lb_core PUBLIC tomlplusplus::tomlplusplus PostgreSQL::PostgreSQL ${ZSTD_LIB} OpenSSL::Crypto CURL::libcurl)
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
    tests/test_drain.cpp
    tests/test_heartbeat.cpp
    tests/test_resync.cpp
    tests/test_recovery.cpp
    tests/test_parquet.cpp
    tests/test_sigv4.cpp
    tests/test_snowflake.cpp
    tests/test_snowflake_auth.cpp
  )
  target_link_libraries(lightbytes_tests PRIVATE lb_core)
  add_test(NAME unit COMMAND lightbytes_tests)
endif()

if(LB_FUZZ)
  add_executable(fuzz_pgoutput fuzz/fuzz_pgoutput.cpp)
  target_link_libraries(fuzz_pgoutput PRIVATE lb_core)
  target_compile_options(fuzz_pgoutput PRIVATE -fsanitize=fuzzer,address,undefined -g)
  target_link_options(fuzz_pgoutput PRIVATE -fsanitize=fuzzer,address,undefined)
endif()
