#pragma once

#include <expected>
#include <string>
#include <vector>

#include "lb/error.hpp"
#include "lb/format/json.hpp"

namespace lb::control {

// The CLI half of the control plane. `lightbytes jobs`, `start` and `stop` are
// clients of exactly the same API the dashboard uses — neither surface can do
// something the other cannot, because there is only one implementation of every
// rule and it lives behind HTTP.
//
// When nothing answers, these say so and name `lightbytes serve`. They never
// quietly run the work locally instead: a verb that executes under a different
// process model depending on whether a daemon happens to be up is how two
// surfaces come to disagree about what "running" means.

struct ClientOptions {
  std::string host = "127.0.0.1";
  std::uint16_t port = 7644;
  std::string token;
  bool json = false;  // print the raw API response instead of a table
};

class Client {
 public:
  explicit Client(ClientOptions opts) : opts_(std::move(opts)) {}

  std::expected<format::Value, Error> get(const std::string& path);
  std::expected<format::Value, Error> post(const std::string& path, const std::string& body);

 private:
  std::expected<format::Value, Error> send(const char* method, const std::string& path,
                                           const std::string& body);
  ClientOptions opts_;
};

// Each returns a process exit code, having already written to stdout/stderr.
int cmd_jobs(const ClientOptions& opts, const std::vector<std::string>& args);
int cmd_pipelines(const ClientOptions& opts);
int cmd_job_start(const ClientOptions& opts, const std::string& pipeline,
                  const std::string& verb, const std::string& table);
int cmd_job_stop(const ClientOptions& opts, const std::string& job_id);

}  // namespace lb::control
