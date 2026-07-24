#include <cstdio>
#include <cstring>
#include <string>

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
};

Args parse_args(int argc, char** argv) {
  Args args;
  if (argc >= 2) args.command = argv[1];
  for (int i = 2; i < argc - 1; ++i) {
    if (std::strcmp(argv[i], "--config") == 0) args.config_path = argv[i + 1];
  }
  return args;
}

void report(const char* status, const char* name, const std::string& detail = {}) {
  std::printf("  [%s] %-38s %s\n", status, name, detail.c_str());
}

// M0 scope: config-level preflights only. Live-Postgres checks (wal_level,
// privileges, replica identities, publication coverage) land with libpq and
// close out the M0 exit criterion.
int cmd_check(const Args& args) {
  std::printf("lightbytes check — config: %s\n\n", args.config_path.c_str());

  auto cfg = lb::Config::load(args.config_path);
  if (!cfg) {
    report("FAIL", "config parses", cfg.error().message);
    return lb::exit_code(cfg.error().cls);
  }
  report("PASS", "config parses");

  if (auto ok = cfg->validate(); !ok) {
    report("FAIL", "config is semantically valid", ok.error().message);
    return lb::exit_code(ok.error().cls);
  }
  report("PASS", "config is semantically valid");
  report("PASS", "slot name is valid", cfg->source.slot);

  const auto mem = lb::parse_memory_limit(cfg->limits.memory);
  report("PASS", "memory limit parses",
         mem->has_value() ? std::to_string(**mem) + " bytes" : "auto");

  const char* live_checks[] = {
      "source reachable, wal_level=logical",
      "replication privilege present",
      "publication exists and covers [tables]",
      "replica identities valid for published tables",
      "max_slot_wal_keep_size advice",
      "sink connectivity",
  };
  for (const char* name : live_checks) {
    report("SKIP", name, "requires live source/sink — lands later in M0");
  }

  std::puts("\nresult: config checks passed; live checks pending");
  return lb::exit_code(lb::ErrorClass::ok);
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
