#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <string>

#include "lb/check.hpp"
#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/pipeline.hpp"
#include "lb/version.hpp"

namespace {
std::atomic<bool> g_stop{false};
void on_signal(int) { g_stop.store(true, std::memory_order_relaxed); }
}  // namespace

namespace {

void print_usage() {
  std::puts(
      "lightbytes — single-binary Postgres CDC replication (Postgres/Snowflake sinks)\n"
      "\n"
      "usage: lightbytes <command> [--config <path>]\n"
      "\n"
      "commands:\n"
      "  check         run preflight checks against the configured source and sinks\n"
      "  setup-source  create/reconcile publication (column lists, row filters)\n"
      "  snapshot      run the parallel initial snapshot (--resume supported)\n"
      "  run           start CDC replication (runs snapshot first if needed)\n"
      "  status        show lag, watermarks, slot health\n"
      "  doctor        explain current alerts with remediation\n"
      "  cutover       final consistency steps (sequence setval, checks)\n"
      "  version       print version\n");
}

struct Args {
  std::string command;
  std::string config_path = "lightbytes.toml";
  bool offline = false;
  bool verbose = false;
  bool until_caught_up = false;
  std::uint64_t stop_after_rows = 0;
};

Args parse_args(int argc, char** argv) {
  Args args;
  if (argc >= 2) args.command = argv[1];
  for (int i = 2; i < argc; ++i) {
    if (std::strcmp(argv[i], "--config") == 0 && i + 1 < argc) args.config_path = argv[i + 1];
    if (std::strcmp(argv[i], "--offline") == 0) args.offline = true;
    if (std::strcmp(argv[i], "--verbose") == 0) args.verbose = true;
    if (std::strcmp(argv[i], "--until-caught-up") == 0) args.until_caught_up = true;
    if (std::strcmp(argv[i], "--stop-after-rows") == 0 && i + 1 < argc) {
      args.stop_after_rows = std::strtoull(argv[i + 1], nullptr, 10);
    }
  }
  return args;
}

int cmd_run(const Args& args) {
  auto cfg = lb::Config::load(args.config_path);
  if (!cfg) {
    std::fprintf(stderr, "config: %s\n", cfg.error().message.c_str());
    return lb::exit_code(cfg.error().cls);
  }
  if (auto ok = cfg->validate(); !ok) {
    std::fprintf(stderr, "config: %s\n", ok.error().message.c_str());
    return lb::exit_code(ok.error().cls);
  }

  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  lb::PipelineOptions opts;
  opts.verbose = args.verbose;
  opts.stop_when_caught_up = args.until_caught_up;
  opts.stop_after_rows = args.stop_after_rows;

  auto stats = lb::run_pipeline(*cfg, opts, g_stop);
  if (!stats) {
    std::fprintf(stderr, "[%s] %s\n", std::string(lb::to_string(stats.error().cls)).c_str(),
                 stats.error().message.c_str());
    return lb::exit_code(stats.error().cls);
  }
  std::printf("frames=%llu batches=%llu rows_in=%llu rows_applied=%llu watermark=%s\n",
              static_cast<unsigned long long>(stats->frames),
              static_cast<unsigned long long>(stats->batches_applied),
              static_cast<unsigned long long>(stats->rows_in),
              static_cast<unsigned long long>(stats->rows_applied),
              stats->watermark.to_string().c_str());
  return 0;
}

int cmd_check(const Args& args) {
  std::printf("lightbytes check — config: %s\n\n", args.config_path.c_str());

  auto cfg = lb::Config::load(args.config_path);
  if (!cfg) {
    std::printf("  [FAIL] %-42s %s\n", "config parses", cfg.error().message.c_str());
    return lb::exit_code(cfg.error().cls);
  }
  std::printf("  [PASS] %-42s\n", "config parses");

  const auto results = lb::run_preflights(*cfg, args.offline);
  int pass = 0, warn = 0, fail = 0, skip = 0;
  for (const auto& r : results) {
    std::printf("  [%s] %-42s %s\n", std::string(lb::to_string(r.status)).c_str(),
                r.name.c_str(), r.detail.c_str());
    switch (r.status) {
      case lb::CheckStatus::pass: ++pass; break;
      case lb::CheckStatus::warn: ++warn; break;
      case lb::CheckStatus::fail: ++fail; break;
      case lb::CheckStatus::skip: ++skip; break;
    }
  }
  std::printf("\nresult: %d passed, %d warning(s), %d failed, %d skipped\n", pass + 1, warn,
              fail, skip);
  return lb::exit_code_for(results);
}

}  // namespace

int main(int argc, char** argv) {
  const Args args = parse_args(argc, argv);

  if (args.command.empty() || args.command == "help" || args.command == "--help") {
    print_usage();
    return 0;
  }
  if (args.command == "version" || args.command == "--version") {
    std::printf("lightbytes %s\n", lb::kVersion);
    return 0;
  }
  if (args.command == "check") {
    return cmd_check(args);
  }
  if (args.command == "run") {
    return cmd_run(args);
  }
  if (args.command == "setup-source" || args.command == "snapshot" ||
      args.command == "status" || args.command == "doctor" || args.command == "cutover") {
    std::fprintf(stderr, "lightbytes %s: not implemented yet (M0 harness)\n",
                 args.command.c_str());
    return lb::exit_code(lb::ErrorClass::internal);
  }
  std::fprintf(stderr, "unknown command '%s'\n\n", args.command.c_str());
  print_usage();
  return lb::exit_code(lb::ErrorClass::config);
}
