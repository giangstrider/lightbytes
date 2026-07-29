#include "lb/control/client.hpp"

#include <cstdio>

#include "lb/net/http.hpp"

namespace lb::control {

namespace {

std::string base(const ClientOptions& o) {
  return "http://" + o.host + ":" + std::to_string(o.port);
}

std::string field(const format::Value& v, std::string_view key) {
  const auto* m = v.find(key);
  if (!m) return {};
  if (const auto s = m->as_string()) return std::string(*s);
  if (const auto n = m->as_number_text()) return std::string(*n);
  if (const auto b = m->as_bool()) return *b ? "true" : "false";
  return {};
}

// The message an operator actually needs when nothing is listening: not "curl
// failed", but which address was tried and what to run.
Error unreachable(const ClientOptions& o, std::string_view detail) {
  return Error{ErrorClass::control_unreachable,
               "no control plane at " + base(o) + " (" + std::string(detail) +
                   ")\n  start one with: lightbytes serve"};
}

void print_error(const Error& e) {
  std::fprintf(stderr, "[%s] %s\n", std::string(to_string(e.cls)).c_str(), e.message.c_str());
}

}  // namespace

std::expected<format::Value, Error> Client::send(const char* method, const std::string& path,
                                                 const std::string& body) {
  net::HttpClient client;
  net::HttpRequest req;
  req.method = method;
  req.url = base(opts_) + path;
  req.body = body;
  req.timeout_seconds = 30;
  if (!body.empty()) req.headers.emplace_back("Content-Type: application/json");
  if (!opts_.token.empty()) req.headers.emplace_back("X-LightBytes-Token: " + opts_.token);

  auto res = client.send(req, ErrorClass::control_unreachable);
  if (!res) return std::unexpected(unreachable(opts_, res.error().message));

  auto parsed = format::parse(res->body);
  if (!parsed) {
    return std::unexpected(Error{ErrorClass::internal,
                                 "control plane returned " + std::to_string(res->status) +
                                     " with a body that is not JSON: " + res->body});
  }
  if (!res->ok()) {
    // The API carries the taxonomy class in the payload, so the CLI can exit
    // with the same code a direct invocation would have.
    const std::string cls = field(*parsed, "class");
    ErrorClass mapped = ErrorClass::config;
    if (cls == "internal") mapped = ErrorClass::internal;
    else if (cls == "resource") mapped = ErrorClass::resource;
    const std::string message = field(*parsed, "error");
    return std::unexpected(
        Error{mapped, message.empty() ? ("HTTP " + std::to_string(res->status)) : message});
  }
  return *parsed;
}

std::expected<format::Value, Error> Client::get(const std::string& path) {
  return send("GET", path, {});
}

std::expected<format::Value, Error> Client::post(const std::string& path,
                                                 const std::string& body) {
  return send("POST", path, body);
}

int cmd_pipelines(const ClientOptions& opts) {
  Client client(opts);
  auto res = client.get("/api/pipelines");
  if (!res) {
    print_error(res.error());
    return exit_code(res.error().cls);
  }
  if (opts.json) {
    std::printf("%s\n", field(*res, "pipelines").c_str());
    return 0;
  }
  const auto* list = res->find("pipelines");
  const auto* rows = list ? list->as_array() : nullptr;
  if (!rows || rows->empty()) {
    std::puts("no pipelines registered");
    return 0;
  }
  std::printf("%-5s %-24s %s\n", "ID", "NAME", "CONFIG");
  for (const auto& p : *rows) {
    const std::string cfg = field(p, "config_path");
    std::printf("%-5s %-24s %s\n", field(p, "id").c_str(), field(p, "name").c_str(),
                cfg.empty() ? "(inline)" : cfg.c_str());
  }
  return 0;
}

int cmd_jobs(const ClientOptions& opts, const std::vector<std::string>& args) {
  Client client(opts);

  // `jobs log <id>` — the tail, once. The dashboard polls the same endpoint.
  if (args.size() >= 2 && args[0] == "log") {
    auto res = client.get("/api/jobs/" + args[1] + "/log");
    if (!res) {
      print_error(res.error());
      return exit_code(res.error().cls);
    }
    const auto* lines = res->find("lines");
    const auto* rows = lines ? lines->as_array() : nullptr;
    if (!rows) return 0;
    for (const auto& l : *rows) {
      const bool err = field(l, "stream") == "err";
      std::fprintf(err ? stderr : stdout, "%s\n", field(l, "line").c_str());
    }
    return 0;
  }

  if (args.size() >= 2 && args[0] == "show") {
    auto res = client.get("/api/jobs/" + args[1]);
    if (!res) {
      print_error(res.error());
      return exit_code(res.error().cls);
    }
    std::printf("job         %s\n", field(*res, "id").c_str());
    std::printf("pipeline    %s\n", field(*res, "pipeline_id").c_str());
    std::printf("verb        %s\n", field(*res, "verb").c_str());
    std::printf("state       %s\n", field(*res, "state").c_str());
    std::printf("pid         %s\n", field(*res, "pid").c_str());
    const std::string code = field(*res, "exit_code");
    const std::string sig = field(*res, "term_signal");
    if (!code.empty()) std::printf("exit code   %s\n", code.c_str());
    // A signal is not an exit code, and the two must not be printed as if they
    // were the same field.
    if (!sig.empty()) std::printf("killed by   signal %s\n", sig.c_str());
    if (const auto* recon = res->find("recon")) {
      std::printf("recon       %s (%s)\n", field(*recon, "verdict").c_str(),
                  field(*recon, "mode").c_str());
    }
    return 0;
  }

  std::string path = "/api/jobs";
  if (args.size() >= 2 && args[0] == "--pipeline") path += "?pipeline=" + args[1];
  auto res = client.get(path);
  if (!res) {
    print_error(res.error());
    return exit_code(res.error().cls);
  }
  const auto* list = res->find("jobs");
  const auto* rows = list ? list->as_array() : nullptr;
  if (!rows || rows->empty()) {
    std::puts("no jobs yet");
    return 0;
  }
  std::printf("%-5s %-5s %-10s %-10s %s\n", "ID", "PIPE", "VERB", "STATE", "RESULT");
  for (const auto& j : *rows) {
    const std::string code = field(j, "exit_code");
    const std::string sig = field(j, "term_signal");
    std::string result;
    if (!sig.empty()) result = "signal " + sig;
    else if (!code.empty()) result = "exit " + code;
    else if (field(j, "state") == "running") result = "pid " + field(j, "pid");
    std::printf("%-5s %-5s %-10s %-10s %s\n", field(j, "id").c_str(),
                field(j, "pipeline_id").c_str(), field(j, "verb").c_str(),
                field(j, "state").c_str(), result.c_str());
  }
  return 0;
}

namespace {

// Operators type the name; the API routes on the id. Resolving here rather than
// making the route accept both keeps `/api/pipelines/{id}` unambiguous — a
// segment that is sometimes an id and sometimes a name is a route that cannot
// tell a typo from a lookup.
std::expected<std::string, Error> resolve_pipeline(Client& client, const std::string& given) {
  const bool numeric = !given.empty() &&
                       given.find_first_not_of("0123456789") == std::string::npos;
  if (numeric) return given;

  auto res = client.get("/api/pipelines");
  if (!res) return std::unexpected(res.error());
  const auto* list = res->find("pipelines");
  const auto* rows = list ? list->as_array() : nullptr;
  if (rows) {
    for (const auto& p : *rows) {
      if (field(p, "name") == given) return field(p, "id");
    }
  }
  return std::unexpected(Error{ErrorClass::config,
                               "no pipeline called '" + given +
                                   "' (see `lightbytes pipelines`)"});
}

}  // namespace

int cmd_job_start(const ClientOptions& opts, const std::string& pipeline, const std::string& verb,
                  const std::string& table) {
  Client client(opts);
  auto id = resolve_pipeline(client, pipeline);
  if (!id) {
    print_error(id.error());
    return exit_code(id.error().cls);
  }
  std::string body = R"({"verb":")" + verb + "\"";
  if (!table.empty()) body += R"(,"args":{"table":")" + table + "\"}";
  body += "}";

  auto res = client.post("/api/pipelines/" + *id + "/jobs", body);
  if (!res) {
    print_error(res.error());
    return exit_code(res.error().cls);
  }
  std::printf("started job %s (%s, pid %s)\n", field(*res, "id").c_str(),
              field(*res, "verb").c_str(), field(*res, "pid").c_str());
  return 0;
}

int cmd_job_stop(const ClientOptions& opts, const std::string& job_id) {
  Client client(opts);
  auto res = client.post("/api/jobs/" + job_id + "/stop", "{}");
  if (!res) {
    print_error(res.error());
    return exit_code(res.error().cls);
  }
  std::printf("stopping job %s\n", job_id.c_str());
  return 0;
}

}  // namespace lb::control
