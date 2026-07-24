#include <cstdio>
#include <cstring>
#include <string>

#include "lb/check.hpp"
#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/version.hpp"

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
};

Args parse_args(int argc, char** argv) {
  Args args;
  if (argc >= 2) args.command = argv[1];
  for (int i = 2; i < argc; ++i) {
    if (std::strcmp(argv[i], "--config") == 0 && i + 1 < argc) args.config_path = argv[i + 1];
    if (std::strcmp(argv[i], "--offline") == 0) args.offline = true;
  }
  return args;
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
  if (args.command == "setup-source" || args.command == "snapshot" || args.command == "run" ||
      args.command == "status" || args.command == "doctor" || args.command == "cutover") {
    std::fprintf(stderr, "lightbytes %s: not implemented yet (M0 harness)\n",
                 args.command.c_str());
    return lb::exit_code(lb::ErrorClass::internal);
  }
  std::fprintf(stderr, "unknown command '%s'\n\n", args.command.c_str());
  print_usage();
  return lb::exit_code(lb::ErrorClass::config);
}
