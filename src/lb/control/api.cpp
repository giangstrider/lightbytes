#include "lb/control/api.hpp"

#include <charconv>
#include <filesystem>
#include <fstream>

#include "lb/config.hpp"
#include "lb/source/ops.hpp"
#include "lb/status.hpp"

namespace lb::control {

namespace {

// Same shape the rest of the project uses to emit JSON (recon/report.cpp,
// sink/bigquery_sql.cpp): hand-built with the strict escaper, no builder
// abstraction. The parser in format/json.hpp reads it back in the tests, and
// Python's json checks it independently, so a payload cannot pass by agreeing
// with itself.
std::string q(std::string_view s) { return "\"" + format::escape(s) + "\""; }

std::string kv(std::string_view key, std::string_view value) {
  return q(key) + ":" + q(value);
}

std::string kn(std::string_view key, std::int64_t value) {
  return q(key) + ":" + std::to_string(value);
}

std::string kb(std::string_view key, bool value) {
  return q(key) + ":" + (value ? "true" : "false");
}

std::string error_json(std::string_view message, std::string_view cls = {}) {
  std::string out = "{" + kv("error", message);
  if (!cls.empty()) out += "," + kv("class", cls);
  return out + "}";
}

HttpServerResponse fail(int status, std::string_view message, std::string_view cls = {}) {
  return HttpServerResponse::json(status, error_json(message, cls));
}

HttpServerResponse from_error(const Error& e) {
  // A control-plane failure keeps its taxonomy class in the payload so a client
  // can react the way a script reacts to the exit code.
  const int status = e.cls == ErrorClass::config ? 400 : 500;
  return fail(status, e.message, to_string(e.cls));
}

std::optional<std::int64_t> parse_id(std::string_view s) {
  std::int64_t v = 0;
  const auto res = std::from_chars(s.data(), s.data() + s.size(), v);
  if (res.ec != std::errc{} || res.ptr != s.data() + s.size() || v <= 0) return std::nullopt;
  return v;
}

std::string job_json(const JobRow& j, bool live) {
  std::string out = "{" + kn("id", j.id) + "," + kn("pipeline_id", j.pipeline_id) + "," +
                    kv("verb", j.verb) + "," + kv("state", to_string(j.state)) + "," +
                    kn("pid", j.pid) + "," + kn("started_at", j.started_at) + "," +
                    kb("stop_requested", j.stop_requested) + "," + kb("live", live) + "," +
                    q("argv") + ":" + (j.argv_json.empty() ? "[]" : j.argv_json);
  // Absent rather than zero. A job that has not ended has no exit code, and
  // rendering one as 0 would read as success.
  if (j.ended_at) out += "," + kn("ended_at", *j.ended_at);
  if (j.exit_code) out += "," + kn("exit_code", *j.exit_code);
  if (j.term_signal) out += "," + kn("term_signal", *j.term_signal);
  return out + "}";
}

std::string pipeline_json(const PipelineRow& p) {
  return "{" + kn("id", p.id) + "," + kv("name", p.name) + "," +
         kv("config_path", p.config_path) + "," + kb("inline_config", !p.config_toml.empty()) +
         "," + kn("created_at", p.created_at) + "}";
}

std::string status_json(const PipelineStatus& s) {
  std::string out = "{";
  out += kv("source", s.source == SourceKind::postgres ? "postgres" : "mysql") + ",";
  out += kv("capture_label", s.capture_label) + ",";
  out += kv("capture_state", s.capture_state) + ",";
  out += kv("invalidation_reason", s.invalidation_reason) + ",";
  out += kn("published_tables", static_cast<std::int64_t>(s.published_tables)) + ",";
  out += kb("sink_reachable", s.sink_reachable) + ",";
  out += kn("lag_bytes", static_cast<std::int64_t>(s.lag_bytes)) + ",";
  out += kv("lag_human", human_bytes(s.lag_bytes)) + ",";
  out += kn("retained_bytes", static_cast<std::int64_t>(s.retained_wal_bytes)) + ",";
  out += kv("retained_human", human_bytes(s.retained_wal_bytes)) + ",";
  out += kn("snapshot_partitions_done", static_cast<std::int64_t>(s.snapshot_partitions_done));
  if (s.source == SourceKind::postgres) {
    // Postgres keeps its own vocabulary, exactly as `status` prints it: an
    // operator cross-checks these names against pg_replication_slots.
    out += "," + kb("slot_exists", s.slot_exists);
    out += "," + kb("slot_active", s.slot_active);
    out += "," + kv("wal_status", s.wal_status);
    out += "," + kv("restart_lsn", s.restart_lsn.to_string());
    out += "," + kv("confirmed_flush_lsn", s.confirmed_flush_lsn.to_string());
    out += "," + kv("source_end", s.current_wal_end.to_string());
    out += "," + kv("sink_watermark", s.sink_watermark.to_string());
  } else {
    // And every other source reports the same facts under its own name. Reusing
    // "slot" here would be actively misleading: nothing is reserved on our
    // behalf, which is the most important operational difference there is.
    out += "," + kv("source_end", s.source_end_text);
    out += "," + kv("capture_floor", s.capture_floor_text);
    out += "," + kv("sink_watermark", s.sink_watermark_text);
  }
  return out + "}";
}

std::string_view severity_name(Severity s) {
  switch (s) {
    case Severity::critical: return "critical";
    case Severity::warning: return "warning";
    case Severity::info: return "info";
  }
  return "info";
}

const format::Value* member(const format::Value* v, std::string_view key) {
  return v ? v->find(key) : nullptr;
}

std::string string_member(const format::Value* v, std::string_view key) {
  const auto* m = member(v, key);
  if (!m) return {};
  const auto s = m->as_string();
  return s ? std::string(*s) : std::string{};
}

// A table name reaches a `--table` flag, never a shell, so this is not about
// escaping. It is about refusing a value that would produce a confusing job
// failure ten seconds later instead of a clear refusal now.
bool plausible_table_name(std::string_view t) {
  if (t.empty() || t.size() > 200) return false;
  for (const char c : t) {
    const bool ok = (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
                    c == '_' || c == '.' || c == '$' || c == '-';
    if (!ok) return false;
  }
  return true;
}

}  // namespace

std::vector<std::string> path_segments(std::string_view path) {
  std::vector<std::string> out;
  std::size_t i = 0;
  while (i < path.size()) {
    while (i < path.size() && path[i] == '/') ++i;
    const std::size_t start = i;
    while (i < path.size() && path[i] != '/') ++i;
    if (i > start) out.emplace_back(path.substr(start, i - start));
  }
  return out;
}

std::expected<JobSpec, Error> build_job_spec(const std::string& verb, const format::Value* args,
                                             const std::string& config_path) {
  JobSpec spec;
  spec.verb = verb;

  if (verb == "run") {
    // --admin-port 0 matters: without it every `run` job would try to bind the
    // port `serve` is already listening on, and the second one would silently
    // lose its /metrics.
    spec.argv = {"run", "--config", config_path, "--admin-port", "0"};
    return spec;
  }
  if (verb == "check") {
    spec.argv = {"check", "--config", config_path};
    return spec;
  }
  if (verb == "snapshot") {
    spec.argv = {"snapshot", "--config", config_path};
    const auto* resume = member(args, "resume");
    if (resume && resume->as_bool().value_or(false)) spec.argv.emplace_back("--resume");
    if (const auto* w = member(args, "workers")) {
      if (const auto n = w->as_u64(); n && *n > 0 && *n <= 256) {
        spec.argv.emplace_back("--workers");
        spec.argv.emplace_back(std::to_string(*n));
      }
    }
    return spec;
  }
  if (verb == "resync") {
    const std::string table = string_member(args, "table");
    if (!plausible_table_name(table)) {
      return std::unexpected(
          Error{ErrorClass::config, "resync needs a schema-qualified table, e.g. public.orders"});
    }
    spec.table = table;
    spec.argv = {"resync", "--config", config_path, "--table", table};
    if (const auto* d = member(args, "drop_replaced");
        d && d->as_bool().value_or(false)) {
      spec.argv.emplace_back("--drop-replaced");
    }
    return spec;
  }
  if (verb == "recon") {
    std::string mode = string_member(args, "mode");
    if (mode.empty()) mode = "schema";
    if (mode != "schema" && mode != "keys" && mode != "rows" && mode != "metrics" &&
        mode != "all") {
      return std::unexpected(
          Error{ErrorClass::config, "unknown recon mode '" + mode + "'"});
    }
    spec.recon_mode = mode;
    spec.argv = {"recon", mode, "--config", config_path, "--json"};
    const std::string table = string_member(args, "table");
    if (!table.empty()) {
      if (!plausible_table_name(table)) {
        return std::unexpected(Error{ErrorClass::config, "not a usable table name"});
      }
      spec.table = table;
      spec.argv.emplace_back("--table");
      spec.argv.emplace_back(table);
    }
    return spec;
  }
  return std::unexpected(Error{ErrorClass::config,
                               "unknown verb '" + verb +
                                   "' (run, snapshot, resync, check, recon)"});
}

Api::Api(Store& store, Supervisor& supervisor, std::string state_dir)
    : store_(store), supervisor_(supervisor), state_dir_(std::move(state_dir)) {}

HttpServerResponse Api::handle(const HttpServerRequest& req) {
  if (req.path == "/healthz") return HttpServerResponse::text(200, "ok\n");
  if (req.path == "/" || req.path == "/index.html") {
    if (dashboard_.empty()) {
      return HttpServerResponse::text(200,
                                      "lightbytes control plane. The API is under /api/.\n");
    }
    return HttpServerResponse::html(dashboard_);
  }

  const auto seg = path_segments(req.path);
  if (!seg.empty() && seg[0] == "api") return route_api(req, seg);
  return fail(404, "no such endpoint");
}

HttpServerResponse Api::route_api(const HttpServerRequest& req,
                                  const std::vector<std::string>& seg) {
  if (seg.size() < 2) return fail(404, "no such endpoint");
  if (seg[1] == "pipelines") return pipelines(req, seg);
  if (seg[1] == "jobs") return jobs(req, seg);
  if (seg[1] == "settings") return settings(req);
  return fail(404, "no such endpoint");
}

std::expected<std::string, Error> Api::config_path_for(const PipelineRow& row) {
  if (row.config_toml.empty()) {
    if (row.config_path.empty()) {
      return std::unexpected(
          Error{ErrorClass::config, "pipeline '" + row.name + "' has no config"});
    }
    // Re-read on every launch rather than cached at registration: editing the
    // file should take effect without re-registering the pipeline.
    return row.config_path;
  }
  std::error_code ec;
  std::filesystem::create_directories(state_dir_, ec);
  const std::string path =
      (std::filesystem::path(state_dir_) / ("pipeline-" + std::to_string(row.id) + ".toml"))
          .string();
  std::ofstream out(path, std::ios::trunc);
  if (!out) {
    return std::unexpected(Error{ErrorClass::config, "cannot write " + path});
  }
  out << row.config_toml;
  out.close();
  return path;
}

HttpServerResponse Api::pipelines(const HttpServerRequest& req,
                                  const std::vector<std::string>& seg) {
  // /api/pipelines
  if (seg.size() == 2) {
    if (req.method == "GET") {
      auto rows = store_.pipelines();
      if (!rows) return from_error(rows.error());
      std::string body = "{\"pipelines\":[";
      for (std::size_t i = 0; i < rows->size(); ++i) {
        if (i) body += ",";
        body += pipeline_json((*rows)[i]);
      }
      return HttpServerResponse::json(200, body + "]}");
    }
    if (req.method == "POST") {
      auto parsed = format::parse(req.body);
      if (!parsed) return fail(400, "body is not JSON: " + parsed.error().message);
      const std::string name = string_member(&*parsed, "name");
      if (name.empty()) return fail(400, "a pipeline needs a name");
      PipelineRow row;
      row.name = name;
      row.config_path = string_member(&*parsed, "config_path");
      row.config_toml = string_member(&*parsed, "config_toml");
      if (row.config_path.empty() && row.config_toml.empty()) {
        return fail(400, "give either config_path or config_toml");
      }
      auto id = store_.put_pipeline(row);
      if (!id) return from_error(id.error());
      auto saved = store_.pipeline(*id);
      if (!saved || !saved->has_value()) return fail(500, "pipeline vanished after writing it");
      return HttpServerResponse::json(201, pipeline_json(**saved));
    }
    return fail(405, "method not allowed here");
  }

  const auto id = parse_id(seg[2]);
  if (!id) return fail(400, "pipeline id must be a positive integer");
  auto row = store_.pipeline(*id);
  if (!row) return from_error(row.error());
  if (!row->has_value()) return fail(404, "no pipeline " + seg[2]);
  const PipelineRow& pipeline = **row;

  // /api/pipelines/{id}
  if (seg.size() == 3) {
    if (req.method == "GET") return HttpServerResponse::json(200, pipeline_json(pipeline));
    if (req.method == "DELETE") {
      // Refuse while something is running under it: the cascade would delete
      // the job row out from under a live process, and the supervisor would
      // then have a child it can no longer describe.
      auto running = store_.jobs(JobQuery{pipeline.id, JobState::running, 1});
      if (running && !running->empty()) {
        return fail(409, "pipeline '" + pipeline.name + "' still has a running job; stop it first");
      }
      if (auto ok = store_.delete_pipeline(pipeline.id); !ok) return from_error(ok.error());
      return HttpServerResponse::json(200, "{\"deleted\":true}");
    }
    return fail(405, "method not allowed here");
  }

  // /api/pipelines/{id}/<action>
  if (seg.size() == 4 && seg[3] == "jobs") {
    if (req.method == "POST") return start_job(req, pipeline.id);
    if (req.method == "GET") {
      auto rows = store_.jobs(JobQuery{pipeline.id, std::nullopt, 100});
      if (!rows) return from_error(rows.error());
      std::string body = "{\"jobs\":[";
      for (std::size_t i = 0; i < rows->size(); ++i) {
        if (i) body += ",";
        body += job_json((*rows)[i], supervisor_.is_running((*rows)[i].id));
      }
      return HttpServerResponse::json(200, body + "]}");
    }
    return fail(405, "method not allowed here");
  }

  if (seg.size() == 4 && (seg[3] == "status" || seg[3] == "check" || seg[3] == "doctor")) {
    if (req.method != "GET") return fail(405, "method not allowed here");
    auto path = config_path_for(pipeline);
    if (!path) return from_error(path.error());
    auto cfg = Config::load(*path);
    if (!cfg) return from_error(cfg.error());

    if (seg[3] == "check") {
      const auto results = source::ops_for(cfg->source_kind).preflight(*cfg, /*offline=*/false);
      std::string body = "{\"checks\":[";
      for (std::size_t i = 0; i < results.size(); ++i) {
        if (i) body += ",";
        body += "{" + kv("name", results[i].name) + "," +
                kv("status", to_string(results[i].status)) + "," +
                kv("detail", results[i].detail) + "}";
      }
      return HttpServerResponse::json(200, body + "]}");
    }

    // Read live, on the request that renders it. Never cached in the store:
    // invariant 1 makes the destination the sole authority, and a stale
    // watermark is worse than none because it is a number a human will believe.
    auto st = source::ops_for(cfg->source_kind).status(*cfg);
    if (!st) return from_error(st.error());
    if (seg[3] == "status") return HttpServerResponse::json(200, status_json(*st));

    const auto findings = diagnose(*st);
    std::string body = "{\"findings\":[";
    for (std::size_t i = 0; i < findings.size(); ++i) {
      if (i) body += ",";
      body += "{" + kv("severity", severity_name(findings[i].severity)) + "," +
              kv("title", findings[i].title) + "," + kv("detail", findings[i].detail) + "," +
              kv("remediation", findings[i].remediation) + "}";
    }
    return HttpServerResponse::json(200, body + "]}");
  }

  return fail(404, "no such endpoint");
}

HttpServerResponse Api::start_job(const HttpServerRequest& req, std::int64_t pipeline_id) {
  auto parsed = format::parse(req.body.empty() ? "{}" : req.body);
  if (!parsed) return fail(400, "body is not JSON: " + parsed.error().message);

  const std::string verb = string_member(&*parsed, "verb");
  if (verb.empty()) return fail(400, "a job needs a verb");

  auto row = store_.pipeline(pipeline_id);
  if (!row || !row->has_value()) return fail(404, "no such pipeline");
  auto path = config_path_for(**row);
  if (!path) return from_error(path.error());

  auto spec = build_job_spec(verb, parsed->find("args"), *path);
  if (!spec) return from_error(spec.error());

  // One streaming job per pipeline. Two `run`s against one Postgres source fight
  // over the slot, and against one MySQL source they evict each other's dump
  // connection by server_id — an intermittent error 1236 rather than a refusal.
  // Refusing here is the only place that can say so clearly.
  if (verb == "run") {
    auto running = store_.jobs(JobQuery{pipeline_id, JobState::running, 100});
    if (!running) return from_error(running.error());
    for (const auto& j : *running) {
      if (j.verb == "run") {
        return fail(409, "pipeline already has a running `run` job (#" + std::to_string(j.id) +
                             "); stop it before starting another");
      }
    }
  }

  JobRequest request;
  request.pipeline_id = pipeline_id;
  request.argv = spec->argv;
  auto job_id = supervisor_.start(request);
  if (!job_id) return from_error(job_id.error());

  if (verb == "recon") {
    ReconRow r;
    r.job_id = *job_id;
    r.mode = spec->recon_mode;
    r.table_name = spec->table;
    r.verdict = "running";
    (void)store_.put_recon(r);
  }

  auto saved = store_.job(*job_id);
  if (!saved || !saved->has_value()) return fail(500, "job vanished after starting it");
  return HttpServerResponse::json(201, job_json(**saved, /*live=*/true));
}

HttpServerResponse Api::jobs(const HttpServerRequest& req, const std::vector<std::string>& seg) {
  // /api/jobs
  if (seg.size() == 2) {
    if (req.method != "GET") return fail(405, "method not allowed here");
    JobQuery query;
    if (const auto p = req.query_param("pipeline"); !p.empty()) query.pipeline_id = parse_id(p);
    if (const auto s = req.query_param("state"); !s.empty()) {
      query.state = job_state_from(s);
      if (!query.state) return fail(400, "unknown job state '" + s + "'");
    }
    if (const auto l = req.query_param("limit"); !l.empty()) {
      if (const auto n = parse_id(l)) query.limit = static_cast<int>(*n);
    }
    auto rows = store_.jobs(query);
    if (!rows) return from_error(rows.error());
    std::string body = "{\"jobs\":[";
    for (std::size_t i = 0; i < rows->size(); ++i) {
      if (i) body += ",";
      body += job_json((*rows)[i], supervisor_.is_running((*rows)[i].id));
    }
    return HttpServerResponse::json(200, body + "]}");
  }

  const auto id = parse_id(seg[2]);
  if (!id) return fail(400, "job id must be a positive integer");
  auto row = store_.job(*id);
  if (!row) return from_error(row.error());
  if (!row->has_value()) return fail(404, "no job " + seg[2]);

  // /api/jobs/{id}
  if (seg.size() == 3) {
    if (req.method != "GET") return fail(405, "method not allowed here");
    std::string body = job_json(**row, supervisor_.is_running(*id));
    if (auto recon = store_.recon(*id); recon && recon->has_value()) {
      body.pop_back();  // reopen the object to nest the recon result
      body += ",\"recon\":{" + kv("mode", (*recon)->mode) + "," +
              kv("table", (*recon)->table_name) + "," + kv("verdict", (*recon)->verdict) + "," +
              q("findings") + ":" +
              ((*recon)->findings_json.empty() ? "null" : (*recon)->findings_json) + "}}";
    }
    return HttpServerResponse::json(200, body);
  }

  // /api/jobs/{id}/log?from=<seq>
  if (seg.size() == 4 && seg[3] == "log") {
    if (req.method != "GET") return fail(405, "method not allowed here");
    std::int64_t from = 0;
    if (const auto f = req.query_param("from"); !f.empty()) {
      if (const auto n = parse_id(f)) from = *n;
    }
    auto lines = store_.log(*id, from, 2000);
    if (!lines) return from_error(lines.error());
    std::string body = "{\"lines\":[";
    for (std::size_t i = 0; i < lines->size(); ++i) {
      if (i) body += ",";
      body += "{" + kn("seq", (*lines)[i].seq) + "," +
              kv("stream", (*lines)[i].stream == LogStream::err ? "err" : "out") + "," +
              kv("line", (*lines)[i].line) + "}";
    }
    body += "]," + kn("next", lines->empty() ? from : lines->back().seq);
    return HttpServerResponse::json(200, body + "}");
  }

  // /api/jobs/{id}/stop
  if (seg.size() == 4 && seg[3] == "stop") {
    if (req.method != "POST") return fail(405, "method not allowed here");
    if ((*row)->state != JobState::running) {
      return fail(409, "job " + seg[2] + " is not running (" +
                           std::string(to_string((*row)->state)) + ")");
    }
    if (auto ok = supervisor_.stop(*id); !ok) return from_error(ok.error());
    return HttpServerResponse::json(202, "{\"stopping\":true}");
  }

  return fail(404, "no such endpoint");
}

HttpServerResponse Api::settings(const HttpServerRequest& req) {
  if (req.method == "GET") {
    auto all = store_.settings();
    if (!all) return from_error(all.error());
    std::string body = "{";
    for (std::size_t i = 0; i < all->size(); ++i) {
      if (i) body += ",";
      body += kv((*all)[i].first, (*all)[i].second);
    }
    return HttpServerResponse::json(200, body + "}");
  }
  if (req.method == "PUT") {
    auto parsed = format::parse(req.body);
    if (!parsed) return fail(400, "body is not JSON: " + parsed.error().message);
    const auto* obj = parsed->as_object();
    if (!obj) return fail(400, "settings must be a JSON object of string values");
    for (const auto& [key, value] : *obj) {
      const auto s = value.as_string();
      if (!s) return fail(400, "setting '" + key + "' must be a string");
      if (auto ok = store_.put_setting(key, *s); !ok) return from_error(ok.error());
    }
    return HttpServerResponse::json(200, "{\"saved\":true}");
  }
  return fail(405, "method not allowed here");
}

}  // namespace lb::control
