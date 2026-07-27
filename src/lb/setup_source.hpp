#pragma once

#include <expected>
#include <string>
#include <vector>

#include "lb/config.hpp"
#include "lb/error.hpp"

namespace lb {

struct SetupAction {
  std::string sql;
  std::string reason;
  bool applied = false;
};

struct SetupResult {
  std::vector<SetupAction> actions;
  bool dry_run = false;
};

// Creates or reconciles the publication from [tables].
//
// This is the mechanism behind projection pushdown: publication column lists
// (PG15+) mean pgoutput never even sends the excluded columns, so unwanted
// bytes never cross the walsender — the one resource in the system that
// client-side engineering cannot scale. Leaving that to documentation, as the
// design audit found, means it never actually happens.
std::expected<SetupResult, Error> setup_source(const Config& cfg, bool dry_run);

}  // namespace lb
