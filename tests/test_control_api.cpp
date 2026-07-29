#include "lb/control/api.hpp"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <string>
#include <thread>

#include "lb/config.hpp"
#include "lb/format/json.hpp"
#include "lb_test.hpp"

namespace {

using namespace lb;
using namespace lb::control;

std::string fresh_dir(const char* name) {
  const auto dir = std::filesystem::temp_directory_path() / name;
  std::error_code ec;
  std::filesystem::remove_all(dir, ec);
  std::filesystem::create_directories(dir, ec);
  return dir.string();
}

HttpServerRequest get(const std::string& path) {
  HttpServerRequest r;
  r.method = "GET";
  const auto q = path.find('?');
  if (q == std::string::npos) {
    r.path = path;
  } else {
    r.path = path.substr(0, q);
    r.query = path.substr(q + 1);
  }
  return r;
}

HttpServerRequest post(const std::string& path, std::string body) {
  HttpServerRequest r;
  r.method = "POST";
  r.path = path;
  r.body = std::move(body);
  return r;
}

// Every response is checked by our own parser *and* by Python's json, the same
// two-parser rule the warehouse sinks use. A payload that is only validated by
// the parser we wrote can pass by agreeing with itself.
bool python_agrees(const std::string& json) {
  const char* python = "/tmp/lbverify/bin/python";
  if (!std::filesystem::exists(python)) return true;  // skips, never fails
  const auto path = std::filesystem::temp_directory_path() / "lb_api_probe.json";
  {
    std::ofstream out(path, std::ios::trunc | std::ios::binary);
    out << json;
  }
  const std::string cmd = std::string(python) + " -c \"import json,sys; json.load(open('" +
                          path.string() + "'))\" 2>/dev/null";
  return std::system(cmd.c_str()) == 0;
}

std::string field(const format::Value& v, std::string_view key) {
  const auto* m = v.find(key);
  if (!m) return {};
  if (const auto s = m->as_string()) return std::string(*s);
  if (const auto n = m->as_number_text()) return std::string(*n);
  if (const auto b = m->as_bool()) return *b ? "true" : "false";
  return {};
}

// Bundles everything an Api needs, so each case is three lines of setup.
struct Rig {
  std::string dir;
  std::optional<Store> store;
  std::optional<Supervisor> supervisor;
  std::optional<Api> api;

  explicit Rig(const char* name) : dir(fresh_dir(name)) {
    auto s = Store::open(dir + "/state.db");
    if (!s) return;
    store.emplace(std::move(*s));
    supervisor.emplace(*store, "/bin/sh");
    api.emplace(*store, *supervisor, dir);
  }
  bool ok() const { return api.has_value(); }

  // Parses a response, asserting it is valid JSON by both parsers.
  std::optional<format::Value> json_of(const HttpServerResponse& res) {
    if (res.content_type != "application/json") return std::nullopt;
    if (!python_agrees(res.body)) return std::nullopt;
    auto parsed = format::parse(res.body);
    if (!parsed) return std::nullopt;
    return *parsed;
  }

  std::int64_t register_pipeline(const char* name, const std::string& toml = "x = 1\n") {
    auto res = api->handle(post("/api/pipelines",
                                std::string(R"({"name":")") + name + R"(","config_toml":")" +
                                    format::escape(toml) + "\"}"));
    auto j = json_of(res);
    if (!j) return 0;
    const std::string id = field(*j, "id");
    return id.empty() ? 0 : std::stoll(id);
  }
};

}  // namespace

LB_TEST(api_path_segments_ignore_empty_and_trailing_slashes) {
  const auto a = path_segments("/api/jobs/7/log");
  LB_REQUIRE(a.size() == 4);
  LB_CHECK(a[0] == "api" && a[1] == "jobs" && a[2] == "7" && a[3] == "log");
  LB_CHECK(path_segments("/api/jobs/").size() == 2);
  LB_CHECK(path_segments("//api//jobs//").size() == 2);
  LB_CHECK(path_segments("/").empty());
  LB_CHECK(path_segments("").empty());
}

// ------------------------------------------------------------ job specs

LB_TEST(api_job_spec_run_disables_the_child_admin_port) {
  auto spec = build_job_spec("run", nullptr, "/etc/x.toml");
  LB_REQUIRE(spec.has_value());
  LB_CHECK(spec->argv[0] == "run");
  // Without this every `run` job would try to bind the port `serve` is already
  // listening on, and quietly lose its own /metrics.
  bool found = false;
  for (std::size_t i = 0; i + 1 < spec->argv.size(); ++i) {
    if (spec->argv[i] == "--admin-port" && spec->argv[i + 1] == "0") found = true;
  }
  LB_CHECK(found);
}

LB_TEST(api_job_spec_recon_asks_for_json_and_defaults_to_schema) {
  auto spec = build_job_spec("recon", nullptr, "/etc/x.toml");
  LB_REQUIRE(spec.has_value());
  LB_REQUIRE(spec->argv.size() >= 2);
  LB_CHECK(spec->argv[0] == "recon");
  LB_CHECK(spec->argv[1] == "schema");
  LB_CHECK(spec->recon_mode == "schema");
  bool json_flag = false;
  for (const auto& a : spec->argv) {
    if (a == "--json") json_flag = true;
  }
  LB_CHECK(json_flag);
}

// Recon's whole point is that either side may be a database, a file or an object
// store, so the dashboard has to be able to name both — and a URI is the only
// complete description of a peer.
LB_TEST(api_job_spec_recon_passes_ad_hoc_endpoints_through) {
  auto parsed = format::parse(
      R"({"mode":"rows","left":"postgres://u@h:5432/app","right":"parquet:///data/o.parquet"})");
  LB_REQUIRE(parsed.has_value());
  auto spec = build_job_spec("recon", &*parsed, "/etc/x.toml");
  LB_REQUIRE(spec.has_value());
  std::string joined;
  for (const auto& a : spec->argv) joined += a + " ";
  LB_CHECK(spec->recon_mode == "rows");
  LB_CHECK(joined.find("--left postgres://u@h:5432/app") != std::string::npos);
  LB_CHECK(joined.find("--right parquet:///data/o.parquet") != std::string::npos);
}

LB_TEST(api_job_spec_recon_refuses_an_endpoint_that_is_not_a_uri) {
  auto parsed = format::parse(R"({"left":"just-a-name"})");
  LB_REQUIRE(parsed.has_value());
  auto spec = build_job_spec("recon", &*parsed, "/etc/x.toml");
  LB_REQUIRE(!spec.has_value());
  LB_CHECK(spec.error().message.find("must be a URI") != std::string::npos);
}

LB_TEST(api_job_spec_recon_forwards_the_documented_switches_and_nothing_else) {
  auto parsed = format::parse(
      R"({"mode":"rows","explain":true,"keyless":true,"emit_repair_sql":true,)"
      R"("show_all_columns":true,"max_diffs":50,"where":"id > 10","nonsense":true})");
  LB_REQUIRE(parsed.has_value());
  auto spec = build_job_spec("recon", &*parsed, "/etc/x.toml");
  LB_REQUIRE(spec.has_value());
  std::string joined;
  for (const auto& a : spec->argv) joined += a + " ";
  LB_CHECK(joined.find("--explain") != std::string::npos);
  LB_CHECK(joined.find("--keyless") != std::string::npos);
  // Safe to expose: it prints statements and never applies them (invariant 6).
  LB_CHECK(joined.find("--emit-repair-sql") != std::string::npos);
  LB_CHECK(joined.find("--all") != std::string::npos);
  LB_CHECK(joined.find("--max-diffs 50") != std::string::npos);
  LB_CHECK(joined.find("--where id > 10") != std::string::npos);
  // The allowlist is the point: an unrecognised key must not become a flag.
  LB_CHECK(joined.find("nonsense") == std::string::npos);
}

// `all` reads like a mode and is not one — main implements four. Naming it would
// produce a job that dies on an unknown verb, which is a worse answer than this.
LB_TEST(api_job_spec_recon_refuses_a_mode_that_does_not_exist) {
  for (const char* bad : {"all", "everything", "schemas"}) {
    const std::string body = std::string(R"({"mode":")") + bad + "\"}";
    auto parsed = format::parse(body);
    LB_REQUIRE(parsed.has_value());
    auto spec = build_job_spec("recon", &*parsed, "/etc/x.toml");
    LB_CHECK(!spec.has_value());
  }
  for (const char* good : {"schema", "keys", "rows", "metrics"}) {
    const std::string body = std::string(R"({"mode":")") + good + "\"}";
    auto parsed = format::parse(body);
    LB_REQUIRE(parsed.has_value());
    LB_CHECK(build_job_spec("recon", &*parsed, "/etc/x.toml").has_value());
  }
}

LB_TEST(api_job_spec_inspect_with_no_table_enumerates_instead_of_failing) {
  auto listing = build_job_spec("inspect", nullptr, "/etc/x.toml");
  LB_REQUIRE(listing.has_value());
  std::string joined;
  for (const auto& a : listing->argv) joined += a + " ";
  LB_CHECK(joined.find("--list") != std::string::npos);

  auto parsed = format::parse(R"({"table":"public.orders","side":"right"})");
  LB_REQUIRE(parsed.has_value());
  auto one = build_job_spec("inspect", &*parsed, "/etc/x.toml");
  LB_REQUIRE(one.has_value());
  std::string j2;
  for (const auto& a : one->argv) j2 += a + " ";
  LB_CHECK(j2.find("--table public.orders") != std::string::npos);
  LB_CHECK(j2.find("--side right") != std::string::npos);
  LB_CHECK(j2.find("--list") == std::string::npos);
}

LB_TEST(api_job_spec_rejects_a_verb_it_does_not_know) {
  auto spec = build_job_spec("rm-rf", nullptr, "/etc/x.toml");
  LB_REQUIRE(!spec.has_value());
  LB_CHECK(spec.error().cls == ErrorClass::config);
  LB_CHECK(spec.error().message.find("unknown verb") != std::string::npos);
}

LB_TEST(api_job_spec_resync_requires_a_table) {
  auto missing = build_job_spec("resync", nullptr, "/etc/x.toml");
  LB_REQUIRE(!missing.has_value());
  LB_CHECK(missing.error().message.find("schema-qualified") != std::string::npos);

  auto parsed = format::parse(R"({"table":"public.orders"})");
  LB_REQUIRE(parsed.has_value());
  auto ok = build_job_spec("resync", &*parsed, "/etc/x.toml");
  LB_REQUIRE(ok.has_value());
  LB_CHECK(ok->table == "public.orders");
}

// Arguments reach a flag, never a shell — there is no shell in the spawn path.
// This refuses anyway, because a value that cannot be a table name should be a
// clear refusal now rather than a confusing job failure ten seconds later.
LB_TEST(api_job_spec_refuses_a_table_name_that_is_not_one) {
  for (const char* bad : {"public.orders; DROP TABLE x", "orders`whoami`", "a b", "orders\nx",
                          "$(id)", ""}) {
    const std::string body = std::string(R"({"table":")") + format::escape(bad) + "\"}";
    auto parsed = format::parse(body);
    LB_REQUIRE(parsed.has_value());
    auto spec = build_job_spec("resync", &*parsed, "/etc/x.toml");
    LB_CHECK(!spec.has_value());
  }
}

LB_TEST(api_job_spec_snapshot_passes_through_bounded_options) {
  auto parsed = format::parse(R"({"resume":true,"workers":4})");
  LB_REQUIRE(parsed.has_value());
  auto spec = build_job_spec("snapshot", &*parsed, "/etc/x.toml");
  LB_REQUIRE(spec.has_value());
  std::string joined;
  for (const auto& a : spec->argv) joined += a + " ";
  LB_CHECK(joined.find("--resume") != std::string::npos);
  LB_CHECK(joined.find("--workers 4") != std::string::npos);

  // An absurd worker count is dropped rather than forwarded.
  auto silly = format::parse(R"({"workers":99999})");
  LB_REQUIRE(silly.has_value());
  auto spec2 = build_job_spec("snapshot", &*silly, "/etc/x.toml");
  LB_REQUIRE(spec2.has_value());
  std::string joined2;
  for (const auto& a : spec2->argv) joined2 += a + " ";
  LB_CHECK(joined2.find("--workers") == std::string::npos);
}

// ------------------------------------------------------------ routing

LB_TEST(api_lists_registers_and_reads_back_a_pipeline) {
  Rig rig("lb_api_pipelines");
  LB_REQUIRE(rig.ok());

  auto empty = rig.api->handle(get("/api/pipelines"));
  LB_CHECK(empty.status == 200);
  auto empty_json = rig.json_of(empty);
  LB_REQUIRE(empty_json.has_value());
  const auto* list = empty_json->find("pipelines");
  LB_REQUIRE(list != nullptr && list->as_array() != nullptr);
  LB_CHECK(list->as_array()->empty());

  auto created = rig.api->handle(
      post("/api/pipelines", R"({"name":"prod","config_path":"/etc/prod.toml"})"));
  LB_CHECK(created.status == 201);
  auto created_json = rig.json_of(created);
  LB_REQUIRE(created_json.has_value());
  LB_CHECK(field(*created_json, "name") == "prod");
  LB_CHECK(field(*created_json, "config_path") == "/etc/prod.toml");

  auto after = rig.api->handle(get("/api/pipelines"));
  auto after_json = rig.json_of(after);
  LB_REQUIRE(after_json.has_value());
  const auto* rows = after_json->find("pipelines")->as_array();
  LB_REQUIRE(rows != nullptr && rows->size() == 1);
}

LB_TEST(api_rejects_a_pipeline_with_no_config_and_one_with_no_name) {
  Rig rig("lb_api_bad_pipeline");
  LB_REQUIRE(rig.ok());

  auto no_name = rig.api->handle(post("/api/pipelines", R"({"config_path":"/x.toml"})"));
  LB_CHECK(no_name.status == 400);
  auto no_config = rig.api->handle(post("/api/pipelines", R"({"name":"x"})"));
  LB_CHECK(no_config.status == 400);
  auto not_json = rig.api->handle(post("/api/pipelines", "this is not json"));
  LB_CHECK(not_json.status == 400);
  // Even a rejection is JSON, so a client never has to guess at the body type.
  LB_CHECK(rig.json_of(not_json).has_value());
}

LB_TEST(api_answers_404_for_an_unknown_pipeline_and_400_for_a_bad_id) {
  Rig rig("lb_api_ids");
  LB_REQUIRE(rig.ok());
  LB_CHECK(rig.api->handle(get("/api/pipelines/999")).status == 404);
  LB_CHECK(rig.api->handle(get("/api/pipelines/abc")).status == 400);
  LB_CHECK(rig.api->handle(get("/api/pipelines/-1")).status == 400);
  LB_CHECK(rig.api->handle(get("/api/nonsense")).status == 404);
  LB_CHECK(rig.api->handle(get("/nonsense")).status == 404);
}

LB_TEST(api_refuses_a_method_the_route_does_not_have) {
  Rig rig("lb_api_methods");
  LB_REQUIRE(rig.ok());
  HttpServerRequest put;
  put.method = "PUT";
  put.path = "/api/pipelines";
  LB_CHECK(rig.api->handle(put).status == 405);
}

LB_TEST(api_starts_a_job_and_records_its_argv) {
  Rig rig("lb_api_start");
  LB_REQUIRE(rig.ok());
  const auto id = rig.register_pipeline("p");
  LB_REQUIRE(id > 0);

  // "/bin/sh -c ..." is what this Supervisor runs, so the verb's argv lands as
  // shell arguments — enough to prove the plumbing without a real pipeline.
  auto res = rig.api->handle(
      post("/api/pipelines/" + std::to_string(id) + "/jobs", R"({"verb":"check"})"));
  LB_CHECK(res.status == 201);
  auto j = rig.json_of(res);
  LB_REQUIRE(j.has_value());
  LB_CHECK(field(*j, "verb") == "check");
  LB_CHECK(field(*j, "state") == "running");
  // The exact argv is kept for the audit trail: what ran, not what was meant.
  const auto* argv = j->find("argv");
  LB_REQUIRE(argv != nullptr && argv->as_array() != nullptr);
  LB_CHECK(!argv->as_array()->empty());
}

LB_TEST(api_start_rejects_an_unknown_verb_before_spawning_anything) {
  Rig rig("lb_api_badverb");
  LB_REQUIRE(rig.ok());
  const auto id = rig.register_pipeline("p");
  LB_REQUIRE(id > 0);

  auto res = rig.api->handle(
      post("/api/pipelines/" + std::to_string(id) + "/jobs", R"({"verb":"sudo"})"));
  LB_CHECK(res.status == 400);

  auto jobs = rig.api->handle(get("/api/jobs"));
  auto j = rig.json_of(jobs);
  LB_REQUIRE(j.has_value());
  const auto* rows = j->find("jobs")->as_array();
  LB_REQUIRE(rows != nullptr);
  // Nothing was recorded, so a rejected verb leaves no ghost in the history.
  LB_CHECK(rows->empty());
}

// Two `run`s against one Postgres source fight over the slot; against one MySQL
// source they evict each other by server_id and surface as an intermittent
// error 1236. A named refusal here is the only place that can say so clearly.
LB_TEST(api_refuses_a_second_run_on_the_same_pipeline) {
  Rig rig("lb_api_one_run");
  LB_REQUIRE(rig.ok());
  const auto id = rig.register_pipeline("p");
  LB_REQUIRE(id > 0);
  const std::string path = "/api/pipelines/" + std::to_string(id) + "/jobs";

  auto first = rig.api->handle(post(path, R"({"verb":"run"})"));
  LB_REQUIRE(first.status == 201);
  auto second = rig.api->handle(post(path, R"({"verb":"run"})"));
  LB_CHECK(second.status == 409);
  auto j = rig.json_of(second);
  LB_REQUIRE(j.has_value());
  LB_CHECK(field(*j, "error").find("already has a running") != std::string::npos);

  // A different verb on the same pipeline is fine: only the streaming one is
  // exclusive.
  auto other = rig.api->handle(post(path, R"({"verb":"check"})"));
  LB_CHECK(other.status == 201);
}

LB_TEST(api_serves_a_job_log_incrementally) {
  Rig rig("lb_api_log");
  LB_REQUIRE(rig.ok());
  const auto pipeline = rig.register_pipeline("p");
  LB_REQUIRE(pipeline > 0);

  JobRow row;
  row.pipeline_id = pipeline;
  row.verb = "run";
  auto job = rig.store->begin_job(row);
  LB_REQUIRE(job.has_value());
  for (const char* line : {"alpha", "beta", "gamma"}) {
    LB_CHECK(rig.store->append_log(*job, LogStream::out, line).has_value());
  }

  auto all = rig.api->handle(get("/api/jobs/" + std::to_string(*job) + "/log"));
  auto j = rig.json_of(all);
  LB_REQUIRE(j.has_value());
  const auto* lines = j->find("lines")->as_array();
  LB_REQUIRE(lines != nullptr && lines->size() == 3);
  LB_CHECK(field(*j, "next") == "3");

  auto tail = rig.api->handle(get("/api/jobs/" + std::to_string(*job) + "/log?from=2"));
  auto tj = rig.json_of(tail);
  LB_REQUIRE(tj.has_value());
  const auto* tail_lines = tj->find("lines")->as_array();
  LB_REQUIRE(tail_lines != nullptr && tail_lines->size() == 1);
  LB_CHECK(field((*tail_lines)[0], "line") == "gamma");
}

// A log line containing quotes, backslashes and control characters must not be
// able to break the document that carries it.
LB_TEST(api_escapes_hostile_output_so_the_response_is_still_json) {
  Rig rig("lb_api_escape");
  LB_REQUIRE(rig.ok());
  const auto pipeline = rig.register_pipeline("p");
  LB_REQUIRE(pipeline > 0);

  JobRow row;
  row.pipeline_id = pipeline;
  row.verb = "run";
  auto job = rig.store->begin_job(row);
  LB_REQUIRE(job.has_value());
  LB_CHECK(rig.store
               ->append_log(*job, LogStream::err,
                            "ERROR: \"quoted\" \\backslash\\ and a tab\there </script>")
               .has_value());

  auto res = rig.api->handle(get("/api/jobs/" + std::to_string(*job) + "/log"));
  auto j = rig.json_of(res);  // parses with ours *and* with Python's json
  LB_REQUIRE(j.has_value());
  const auto* lines = j->find("lines")->as_array();
  LB_REQUIRE(lines != nullptr && lines->size() == 1);
  LB_CHECK(field((*lines)[0], "line").find("\"quoted\"") != std::string::npos);
  LB_CHECK(field((*lines)[0], "stream") == "err");
}

LB_TEST(api_stop_refuses_a_job_that_is_not_running) {
  Rig rig("lb_api_stop");
  LB_REQUIRE(rig.ok());
  const auto pipeline = rig.register_pipeline("p");
  LB_REQUIRE(pipeline > 0);

  JobRow row;
  row.pipeline_id = pipeline;
  row.verb = "check";
  auto job = rig.store->begin_job(row);
  LB_REQUIRE(job.has_value());
  LB_CHECK(rig.store->finish_job(*job, JobOutcome{JobState::exited, 0, std::nullopt}).has_value());

  auto res = rig.api->handle(post("/api/jobs/" + std::to_string(*job) + "/stop", "{}"));
  LB_CHECK(res.status == 409);
  LB_CHECK(rig.api->handle(post("/api/jobs/4242/stop", "{}")).status == 404);
}

LB_TEST(api_deleting_a_pipeline_with_a_running_job_is_refused) {
  Rig rig("lb_api_delete");
  LB_REQUIRE(rig.ok());
  const auto id = rig.register_pipeline("p");
  LB_REQUIRE(id > 0);
  auto started = rig.api->handle(
      post("/api/pipelines/" + std::to_string(id) + "/jobs", R"({"verb":"run"})"));
  LB_REQUIRE(started.status == 201);

  HttpServerRequest del;
  del.method = "DELETE";
  del.path = "/api/pipelines/" + std::to_string(id);
  auto res = rig.api->handle(del);
  // The cascade would delete the job row out from under a live process, and the
  // supervisor would then hold a child it can no longer describe.
  LB_CHECK(res.status == 409);
}

LB_TEST(api_settings_round_trip) {
  Rig rig("lb_api_settings");
  LB_REQUIRE(rig.ok());

  HttpServerRequest put;
  put.method = "PUT";
  put.path = "/api/settings";
  put.body = R"({"poll_interval":"2s","theme":"dark"})";
  LB_CHECK(rig.api->handle(put).status == 200);

  auto res = rig.api->handle(get("/api/settings"));
  auto j = rig.json_of(res);
  LB_REQUIRE(j.has_value());
  LB_CHECK(field(*j, "poll_interval") == "2s");
  LB_CHECK(field(*j, "theme") == "dark");

  // Non-string values are refused rather than coerced: a setting that reads
  // back as a different type than it was written is a bug waiting to be blamed
  // on the UI.
  put.body = R"({"workers":8})";
  LB_CHECK(rig.api->handle(put).status == 400);
}

// The dashboard renders "postgres → iceberg" from these, so they have to be
// read out of the config rather than guessed from the name.
LB_TEST(api_reports_what_each_pipeline_is_made_of) {
  Rig rig("lb_api_shape");
  LB_REQUIRE(rig.ok());
  const auto id = rig.register_pipeline("shaped",
                                        "[source.mysql]\n"
                                        "user = \"repl\"\n"
                                        "server_id = 7\n"
                                        "[sink.clickhouse]\n"
                                        "url = \"http://127.0.0.1:8123\"\n"
                                        "[tables]\n"
                                        "include = [\"app.orders\"]\n");
  LB_REQUIRE(id > 0);

  auto res = rig.api->handle(get("/api/pipelines"));
  auto j = rig.json_of(res);
  LB_REQUIRE(j.has_value());
  const auto* rows = j->find("pipelines")->as_array();
  LB_REQUIRE(rows != nullptr && rows->size() == 1);
  LB_CHECK(field((*rows)[0], "source") == "mysql");
  LB_CHECK(field((*rows)[0], "sink") == "clickhouse");
}

// One unparsable config must not blank the list for every other pipeline: the
// failure is a field on the row, not a 500 for the page.
LB_TEST(api_reports_a_broken_config_as_a_field_not_a_failure) {
  Rig rig("lb_api_badconfig");
  LB_REQUIRE(rig.ok());
  LB_REQUIRE(rig.register_pipeline("broken", "this is not = valid toml [[[\n") > 0);

  auto res = rig.api->handle(get("/api/pipelines"));
  LB_CHECK(res.status == 200);
  auto j = rig.json_of(res);
  LB_REQUIRE(j.has_value());
  const auto* rows = j->find("pipelines")->as_array();
  LB_REQUIRE(rows != nullptr && rows->size() == 1);
  LB_CHECK(!field((*rows)[0], "config_error").empty());
  LB_CHECK(field((*rows)[0], "name") == "broken");
}

// What this build can do, asked rather than assumed. The sink list comes from
// Config::sink_table() — THE list — so a sink added there shows up here without
// anyone remembering to update the page.
LB_TEST(api_capabilities_reports_the_real_sinks_and_endpoint_support) {
  Rig rig("lb_api_caps");
  LB_REQUIRE(rig.ok());
  auto res = rig.api->handle(get("/api/capabilities"));
  LB_CHECK(res.status == 200);
  auto j = rig.json_of(res);
  LB_REQUIRE(j.has_value());

  const auto* sinks = j->find("sinks");
  LB_REQUIRE(sinks != nullptr && sinks->as_array() != nullptr);
  // Every sink the config knows, generated rather than hand-listed.
  const Config empty;
  LB_CHECK(sinks->as_array()->size() == empty.sink_table().size());

  const auto* modes = j->find("recon_modes");
  LB_REQUIRE(modes != nullptr && modes->as_array() != nullptr);
  LB_CHECK(modes->as_array()->size() == 4);

  // csv, tsv AND parquet are built in and must be offered whether or not DuckDB
  // loaded — parquet reads through this project's own reader, which is the whole
  // point of it existing: the static binary can dlopen nothing. The rest are
  // honest about what this machine can actually run.
  //
  // This assertion is why CI caught the capabilities change and a developer
  // machine with DuckDB installed could not: it used to read
  // `duckdb == (parquet is listed)`, which is true on both sides of the
  // implication when DuckDB is present.
  const auto* endpoints = j->find("recon_endpoints");
  LB_REQUIRE(endpoints != nullptr && endpoints->as_array() != nullptr);
  std::string joined;
  for (const auto& e : *endpoints->as_array()) joined += std::string(e.as_string().value_or("")) + ",";
  LB_CHECK(joined.find("postgres") != std::string::npos);
  LB_CHECK(joined.find("csv") != std::string::npos);
  LB_CHECK(joined.find("parquet") != std::string::npos);
  const bool duckdb = field(*j, "duckdb") == "true";
  // json/xlsx/iceberg have no built-in reader, so these are the ones that must
  // appear if and only if libduckdb loaded here. Offering an operator a
  // comparison the binary can never run is the lie this endpoint exists to
  // prevent.
  LB_CHECK(duckdb == (joined.find("iceberg") != std::string::npos));
  LB_CHECK(duckdb == (joined.find("xlsx") != std::string::npos));
  LB_CHECK(!field(*j, "duckdb_note").empty());
}

// The results panel reads verdicts from the job LIST, so a verdict that only
// appeared on the detail endpoint would cost one request per row to show a pill.
LB_TEST(api_job_list_carries_each_recon_verdict) {
  Rig rig("lb_api_list_recon");
  LB_REQUIRE(rig.ok());
  const auto pipeline = rig.register_pipeline("p");
  LB_REQUIRE(pipeline > 0);

  JobRow row;
  row.pipeline_id = pipeline;
  row.verb = "recon";
  auto job = rig.store->begin_job(row);
  LB_REQUIRE(job.has_value());
  ReconRow r;
  r.job_id = *job;
  r.mode = "rows";
  r.table_name = "public.orders";
  r.verdict = "mismatch";
  r.findings_json = R"({"only_left":3,"only_right":1,"differing":2})";
  LB_CHECK(rig.store->put_recon(r).has_value());

  auto res = rig.api->handle(get("/api/jobs"));
  auto j = rig.json_of(res);
  LB_REQUIRE(j.has_value());
  const auto* rows = j->find("jobs")->as_array();
  LB_REQUIRE(rows != nullptr && rows->size() == 1);
  const auto* recon = (*rows)[0].find("recon");
  LB_REQUIRE(recon != nullptr);
  LB_CHECK(field(*recon, "verdict") == "mismatch");
  LB_CHECK(field(*recon, "mode") == "rows");
  // The report is nested as real JSON, not as a string that a client would have
  // to parse a second time.
  const auto* findings = recon->find("findings");
  LB_REQUIRE(findings != nullptr && findings->as_object() != nullptr);
  LB_CHECK(field(*findings, "only_left") == "3");
}

LB_TEST(api_healthz_answers_without_touching_the_store) {
  Rig rig("lb_api_healthz");
  LB_REQUIRE(rig.ok());
  auto res = rig.api->handle(get("/healthz"));
  LB_CHECK(res.status == 200);
  LB_CHECK(res.body == "ok\n");
}

LB_TEST(api_serves_the_dashboard_at_the_root_once_one_is_set) {
  Rig rig("lb_api_dashboard");
  LB_REQUIRE(rig.ok());
  auto before = rig.api->handle(get("/"));
  LB_CHECK(before.status == 200);

  rig.api->set_dashboard("<h1>lightbytes</h1>");
  auto after = rig.api->handle(get("/"));
  LB_CHECK(after.status == 200);
  LB_CHECK(after.content_type.starts_with("text/html"));
  LB_CHECK(after.body == "<h1>lightbytes</h1>");
}

// An inline config has no file, and the spawned verb needs a path. Materialise
// it next to the state database.
LB_TEST(api_materialises_an_inline_config_before_launching_a_job) {
  Rig rig("lb_api_inline");
  LB_REQUIRE(rig.ok());
  const auto id = rig.register_pipeline("inline", "[source.postgres]\ndsn = \"x\"\n");
  LB_REQUIRE(id > 0);

  auto res = rig.api->handle(
      post("/api/pipelines/" + std::to_string(id) + "/jobs", R"({"verb":"check"})"));
  LB_REQUIRE(res.status == 201);

  const auto path =
      std::filesystem::path(rig.dir) / ("pipeline-" + std::to_string(id) + ".toml");
  LB_REQUIRE(std::filesystem::exists(path));
  std::ifstream in(path);
  const std::string content((std::istreambuf_iterator<char>(in)),
                            std::istreambuf_iterator<char>());
  LB_CHECK(content.find("[source.postgres]") != std::string::npos);
}
