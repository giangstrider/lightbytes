#pragma once

#include <string>
#include <vector>

#include "lb/control/store.hpp"
#include "lb/control/supervisor.hpp"
#include "lb/format/json.hpp"
#include "lb/http.hpp"

namespace lb::control {

// The control API (DESIGN §18.5). This is *the* contract: the dashboard and the
// CLI verbs are both clients of it, so anything either can do is expressible
// here, and it is this — never the HTML — that the tests exercise.
//
// Routing and body handling are pure enough to drive without a socket, which is
// what `handle()` being a plain function of a request buys.

// Translates a requested verb into the argv `serve` will spawn.
//
// An allowlist, and typed. There is no shell anywhere in the spawn path, so
// nothing here can be made to mean something else by quoting — but the verb is
// still an enum rather than a string the caller supplies, because "run whatever
// verb you name" is one refactor away from "run whatever you name".
struct JobSpec {
  std::string verb;                 // as recorded: run, snapshot, resync, check, recon
  std::vector<std::string> argv;    // what actually gets executed
  std::string recon_mode;           // set only for recon, for the result row
  std::string table;                // set for resync and recon
};

std::expected<JobSpec, Error> build_job_spec(const std::string& verb,
                                             const format::Value* args,
                                             const std::string& config_path);

class Api {
 public:
  // `state_dir` is where inline configs are materialised — a pipeline created
  // entirely through the dashboard has TOML but no file, and the spawned verb
  // needs a path.
  Api(Store& store, Supervisor& supervisor, std::string state_dir);

  HttpServerResponse handle(const HttpServerRequest& req);

  // The dashboard, served at "/". Empty until C4 wires the asset in.
  void set_dashboard(std::string html) { dashboard_ = std::move(html); }

 private:
  HttpServerResponse route_api(const HttpServerRequest& req,
                               const std::vector<std::string>& seg);
  HttpServerResponse pipelines(const HttpServerRequest& req,
                               const std::vector<std::string>& seg);
  HttpServerResponse jobs(const HttpServerRequest& req, const std::vector<std::string>& seg);
  HttpServerResponse settings(const HttpServerRequest& req);
  HttpServerResponse capabilities(const HttpServerRequest& req);
  HttpServerResponse start_job(const HttpServerRequest& req, std::int64_t pipeline_id);

  // Resolves the config path a job should be given, materialising inline TOML
  // into `state_dir_` when that is what the pipeline holds.
  std::expected<std::string, Error> config_path_for(const PipelineRow& row);

  Store& store_;
  Supervisor& supervisor_;
  std::string state_dir_;
  std::string dashboard_;
};

// Splits "/api/jobs/7/log" into {"api","jobs","7","log"}. Empty segments are
// dropped, so a trailing slash does not change the route.
std::vector<std::string> path_segments(std::string_view path);

}  // namespace lb::control
