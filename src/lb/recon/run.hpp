#pragma once

#include <string>

#include "lb/config.hpp"

namespace lb::recon {

// Which side an `inspect` reads.
enum class Side { left, right };

struct Options {
  std::string table;        // "public.orders", or the left name for a pair
  std::string right_table;  // overrides the right's name when it differs
  std::string left_uri;     // ad-hoc endpoints, for use with no config file
  std::string right_uri;
  Side side = Side::left;
  bool json = false;
  bool list = false;   // inspect with no --table: enumerate relations
  bool force = false;  // proceed past a blocker
};

// Both return the process exit code, having already written to stdout/stderr:
// 0 clean, 21 differences, 22 blocked, or an ErrorClass code for a failure to run.
int run_inspect(const Config& cfg, const Options& opts);
int run_schema_diff(const Config& cfg, const Options& opts);

}  // namespace lb::recon
