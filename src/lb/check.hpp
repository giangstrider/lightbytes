#pragma once

#include <string>
#include <string_view>
#include <vector>

#include "lb/config.hpp"

namespace lb {

enum class CheckStatus { pass, warn, fail, skip };

constexpr std::string_view to_string(CheckStatus s) {
  switch (s) {
    case CheckStatus::pass: return "PASS";
    case CheckStatus::warn: return "WARN";
    case CheckStatus::fail: return "FAIL";
    case CheckStatus::skip: return "SKIP";
  }
  return "?";
}

struct CheckResult {
  CheckStatus status;
  std::string name;
  std::string detail;
  ErrorClass error_class = ErrorClass::ok;  // set when status == fail
};

// Runs every preflight: config-level always; live source/sink checks unless
// offline. Returns results in execution order — the caller renders them and
// derives the process exit code from the first failure.
std::vector<CheckResult> run_preflights(const Config& cfg, bool offline);

// The sink half, on its own: identical for every source, so a source's own preflights
// append these rather than reimplementing them.
void check_sinks(const Config& cfg, std::vector<CheckResult>& out);

// The Iceberg delete-mode choice. Surfaced even with --offline: it is pure config with a
// permanent consequence, and offline is exactly when a config is being reviewed.
void check_iceberg_delete_mode(const Config& cfg, std::vector<CheckResult>& out);

int exit_code_for(const std::vector<CheckResult>& results);

// Glob-style table pattern match: '*' matches any run of characters
// ("public.*", "*.orders", "public.user_*"). Used for [tables] include/exclude.
bool matches_pattern(std::string_view name, std::string_view pattern);

// True if `table` ("schema.name") is selected by the include/exclude lists:
// empty include list selects everything; exclude wins over include.
bool table_selected(const TablesConfig& tables, std::string_view table);

}  // namespace lb
