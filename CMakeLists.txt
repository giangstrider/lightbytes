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

option(LB_STATIC "Fully static link (musl targets)" OFF)
if(LB_STATIC)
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

add_library(lb_core
  src/lb/check.cpp
  src/lb/config.cpp
  src/lb/metrics.cpp
  src/lb/batch.cpp
  src/lb/drain.cpp
  src/lb/http.cpp
  src/lb/pg/conn.cpp
  src/lb/pg/replication.cpp
  src/lb/pipeline.cpp
  src/lb/pivot.cpp
  src/lb/relation.cpp
  src/lb/sink/postgres.cpp
  src/lb/setup_source.cpp
  src/lb/snapshot.cpp
  src/lb/status.cpp
  src/lb/pgoutput/frame.cpp
  src/lb/pgoutput/parser.cpp
)
target_include_directories(lb_core PUBLIC src)
target_link_libraries(lb_core PUBLIC tomlplusplus::tomlplusplus PostgreSQL::PostgreSQL)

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
