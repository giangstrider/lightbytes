#pragma once

#include <atomic>
#include <cstdint>
#include <string>

namespace lb::control {

struct ServeOptions {
  std::string state_path = "lightbytes.db";
  std::uint16_t port = 7644;
  std::string bind_address = "127.0.0.1";
  std::string token;  // from --token or LB_CONTROL_TOKEN
  bool verbose = false;
  // On shutdown, stop the jobs this process started. Off by default: restarting
  // the dashboard should not kill a six-hour snapshot, and the adoption path
  // exists precisely so a supervisor can come back to work already in flight.
  bool stop_jobs_on_exit = false;
};

// Runs the control plane until `stop` is set. Returns a process exit code.
int run_serve(const ServeOptions& opts, const std::atomic<bool>& stop);

}  // namespace lb::control
