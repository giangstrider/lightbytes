#include "lb/control/serve.hpp"

#include <chrono>
#include <cstdio>
#include <filesystem>
#include <thread>

#include "lb/control/api.hpp"
#include "lb/control/assets.hpp"
#include "lb/control/store.hpp"
#include "lb/control/supervisor.hpp"
#include "lb/format/json.hpp"
#include "lb/http.hpp"
#include "lb/metrics.hpp"

namespace lb::control {

namespace {

// A finished recon job's verdict, from its exit code. The three are kept apart
// all the way to the dashboard because DESIGN §17.9 is explicit that "found
// differences" and "could not tell you" are different alerts — a surface that
// renders both as "failed" makes that mistake exactly once, and then never
// notices it made it.
std::string recon_verdict(const JobRow& job) {
  if (job.state == JobState::signalled) return "killed";
  if (job.state == JobState::orphaned) return "unknown";
  const int code = job.exit_code.value_or(-1);
  if (code == 0) return "clean";
  if (code == exit_code(ErrorClass::recon_mismatch)) return "mismatch";
  if (code == exit_code(ErrorClass::recon_incomparable)) return "incomparable";
  return "failed";
}

// Collects the stdout of a finished recon job into its result row.
//
// Polled from serve's loop rather than hooked into the supervisor, so the
// control plane holds no compile-time dependency on recon at all — it spawns
// `lightbytes recon … --json` and reads what comes back, which is why the recon
// branch moving under another session cannot break this.
void harvest_recon(Store& store, const JobRow& job) {
  auto existing = store.recon(job.id);
  if (!existing || !existing->has_value()) return;
  if ((*existing)->verdict != "running") return;  // already harvested

  std::string stdout_text;
  if (auto lines = store.log(job.id, 0, 100000); lines) {
    for (const auto& l : *lines) {
      if (l.stream == LogStream::out) stdout_text += l.line;
    }
  }

  ReconRow row = **existing;
  row.verdict = recon_verdict(job);
  // Store the report only if it really is JSON. Keeping unparsable output in a
  // field the dashboard splices into a JSON document would produce a response
  // that no client can read — and the failure would look like a broken API
  // rather than a broken job.
  if (!stdout_text.empty() && format::parse(stdout_text).has_value()) {
    row.findings_json = stdout_text;
  }
  (void)store.put_recon(row);
}

}  // namespace

int run_serve(const ServeOptions& opts, const std::atomic<bool>& stop) {
  auto exe = self_executable_path();
  if (!exe) {
    std::fprintf(stderr, "[%s] %s\n", std::string(to_string(exe.error().cls)).c_str(),
                 exe.error().message.c_str());
    return exit_code(exe.error().cls);
  }

  auto store = Store::open(opts.state_path);
  if (!store) {
    std::fprintf(stderr, "[%s] %s\n", std::string(to_string(store.error().cls)).c_str(),
                 store.error().message.c_str());
    return exit_code(store.error().cls);
  }

  Supervisor supervisor(*store, *exe);

  // First thing, before anything can be started: decide what happened to every
  // job a previous `serve` left behind. Those rows were written by a process
  // that is no longer here to finish them.
  std::int64_t adopted = 0;
  auto orphaned = supervisor.reconcile(&adopted);
  if (!orphaned) {
    std::fprintf(stderr, "[%s] %s\n", std::string(to_string(orphaned.error().cls)).c_str(),
                 orphaned.error().message.c_str());
    return exit_code(orphaned.error().cls);
  }
  if (*orphaned > 0 || adopted > 0) {
    std::printf("recovered %d orphaned job(s), re-adopted %lld still running\n", *orphaned,
                static_cast<long long>(adopted));
  }

  const std::string state_dir =
      std::filesystem::path(opts.state_path).parent_path().empty()
          ? std::string(".")
          : std::filesystem::path(opts.state_path).parent_path().string();
  Api api(*store, supervisor, state_dir);
  api.set_dashboard(std::string(kDashboardHtml));

  AdminServer::Options http;
  http.port = opts.port;
  http.bind_address = opts.bind_address;
  http.token = opts.token;
  auto server = AdminServer::start(http, [&api](const HttpServerRequest& req) {
    // Unchanged from what `run` has always served, byte for byte: Prometheus
    // scrapes this and the exposition content type is part of the contract.
    if (req.path == "/metrics") {
      return HttpServerResponse{200, "text/plain; version=0.0.4",
                                MetricsRegistry::global().render(), {}};
    }
    return api.handle(req);
  });
  if (!server) {
    std::fprintf(stderr, "[%s] %s\n", std::string(to_string(server.error().cls)).c_str(),
                 server.error().message.c_str());
    return exit_code(server.error().cls);
  }

  std::printf("lightbytes control plane on http://%s:%u  (state: %s)\n",
              opts.bind_address.c_str(), server->port(), opts.state_path.c_str());
  if (opts.token.empty()) {
    std::printf("  loopback only, no token — reach it from elsewhere over an SSH tunnel\n");
  }
  std::fflush(stdout);

  while (!stop.load(std::memory_order_relaxed)) {
    supervisor.poll();
    // Recon results are harvested here rather than in the supervisor, so the
    // supervisor stays a supervisor.
    if (auto recent = store->jobs(JobQuery{std::nullopt, std::nullopt, 50}); recent) {
      for (const auto& job : *recent) {
        if ((job.verb == "recon" || job.verb == "inspect") && job.state != JobState::running) {
          harvest_recon(*store, job);
        }
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }

  const auto live = supervisor.running();
  if (opts.stop_jobs_on_exit) {
    for (const auto& job : live) {
      (void)supervisor.stop(job.job_id);
    }
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (std::chrono::steady_clock::now() < deadline && !supervisor.running().empty()) {
      supervisor.poll();
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    std::printf("\nstopped %zu job(s)\n", live.size());
  } else if (!live.empty()) {
    // Said out loud, because the alternative is an operator believing they shut
    // everything down. The jobs are still running and still recorded; the next
    // `serve` will re-adopt the ones that are genuinely still theirs.
    std::printf("\n%zu job(s) left running:\n", live.size());
    for (const auto& job : live) {
      std::printf("  job %lld (pid %d) — still replicating; `lightbytes serve` will re-adopt it\n",
                  static_cast<long long>(job.job_id), job.pid);
    }
    std::printf("  start with --stop-jobs to stop them on shutdown instead\n");
  }
  return 0;
}

}  // namespace lb::control
