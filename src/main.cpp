#include <atomic>
#include <csignal>
#include <cstdio>
#include <cstring>
#include <expected>
#include <string>

#include <cstdlib>

#include "lb/check.hpp"
#include "lb/config.hpp"
#include "lb/control/client.hpp"
#include "lb/control/serve.hpp"
#include "lb/error.hpp"
#include "lb/pipeline.hpp"
#include "lb/recon/run.hpp"
#include "lb/resync.hpp"
#include "lb/snapshot.hpp"
#include "lb/setup_source.hpp"
#include "lb/status.hpp"
#include "lb/source/ops.hpp"
#include "lb/net/http.hpp"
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
      "  resync        rebuild one table and swap it in (--table schema.name)\n"
      "  status        show lag, watermarks, slot health\n"
      "  doctor        explain current alerts with remediation\n"
      "  serve         control plane: dashboard + JSON API on 127.0.0.1:7644\n"
      "  pipelines     list pipelines registered with a running `serve`\n"
      "  jobs          list jobs (jobs show <id>, jobs log <id>)\n"
      "  start/stop    start a job on a pipeline, or stop one by id\n"
      "  inspect       show one relation's schema (--table, --side left|right)\n"
      "  recon schema  compare two schemas (only what differs; --all for every column)\n"
      "  recon keys    compare membership by key: in left not right, and back\n"
      "  recon rows    compare whole rows by digest (--explain names the columns)\n"
      "                --keyless compares as multisets when neither side has a key\n"
      "                --emit-repair-sql prints statements; it never runs them\n"
      "                --out FILE writes EVERY difference (csv|ndjson); the summary\n"
      "                on stdout stays, but --max-diffs never truncates the file\n"
      "                --resume-from K / --key-range LO:HI shard a large comparison\n"
      "                --json-mode text, --float-digits N, --char-padding keep|trim,\n"
      "                --adopt-schema left|right|none override the rendering\n"
      "                --at-rest refuses to compare until the destination has applied\n"
      "                everything the source held when we looked (exit 22 if it has not)\n"
      "                --on-lag recheck compares anyway, then WAITS for the watermark\n"
      "                to reach that position and re-reads: what resolves is lag,\n"
      "                what survives is drift. --lag-timeout N bounds both (60s)\n"
      "                --no-consistent-scan drops the per-side REPEATABLE READ\n"
      "                snapshot; faster on a huge table, but a row moving between\n"
      "                two pages then reads as a difference that is not there\n"
      "  recon metrics count, distinct, nulls, sum/min/max, plus declared queries\n"
      "  recon all     schema, then rows\n"
      "  cutover       final consistency steps (sequence setval, checks)\n"
      "  version       print version\n"
      "\n"
      "reconciliation endpoints default to the configured source and sink; override\n"
      "with --left/--right URIs, e.g. --right 'clickhouse://user@host:8123/cdc'.\n"
      "exit codes: 21 differences found, 22 the two cannot be compared.\n");
}

struct Args {
  std::string command;
  std::string subcommand;
  std::string config_path = "lightbytes.toml";
  bool offline = false;
  bool verbose = false;
  bool until_caught_up = false;
  bool static_sizing = false;
  std::uint16_t admin_port = 7644;
  bool dry_run = false;
  std::uint64_t stop_after_rows = 0;
  bool resume = false;
  bool no_lock = false;
  int workers = 0;
  std::uint64_t rows_per_partition = 0;
  std::string table;
  bool drop_replaced = false;
  int max_rounds = 0;
  std::string right_table;
  std::string left_uri;
  std::string right_uri;
  std::string side = "left";
  bool json = false;
  bool list = false;
  bool force = false;
  bool explain = false;
  bool print_sql = false;
  bool keyless = false;
  bool emit_repair_sql = false;
  std::string out_path;
  std::string out_format = "csv";
  bool show_all_columns = false;
  std::string spill_dir;
  std::size_t spill_budget = 0;
  std::size_t max_diffs = 20;
  std::size_t page = 10000;
  std::string where;
  int recheck_after = -1;
  bool at_rest = false;
  std::string on_lag;  // "" | "recheck" | "ignore"; validated where recon runs
  bool no_consistent_scan = false;
  int lag_timeout = 60;
  bool json_as_text = false;
  int float_places = 0;
  bool keep_char_padding = false;
  std::string adopt_schema;
  std::string resume_from;
  std::string key_range;
  // Control plane.
  std::string state_path = "lightbytes.db";
  std::string bind_address = "127.0.0.1";
  std::string token;
  std::string host = "127.0.0.1";
  std::uint16_t control_port = 7644;
  bool stop_jobs_on_exit = false;
  std::string pipeline;
  std::string verb;
  std::vector<std::string> rest;  // positional arguments after the verb
};

Args parse_args(int argc, char** argv) {
  Args args;
  if (argc >= 2) args.command = argv[1];
  // `recon <mode>`: the only two-word verb, so the subcommand is read only when
  // argv[2] is not a flag.
  int first_flag = 2;
  if (argc >= 3 && args.command == "recon" && argv[2][0] != '-') {
    args.subcommand = argv[2];
    first_flag = 3;
  }
  // `jobs show 7`, `stop 7`, `start main run` — the control verbs take bare
  // positional arguments, which the flag loop below would otherwise ignore.
  if (args.command == "jobs" || args.command == "start" || args.command == "stop" ||
      args.command == "pipelines") {
    for (int i = 2; i < argc && argv[i][0] != '-'; ++i) args.rest.emplace_back(argv[i]);
    first_flag = 2 + static_cast<int>(args.rest.size());
  }
  for (int i = first_flag; i < argc; ++i) {
    if (std::strcmp(argv[i], "--config") == 0 && i + 1 < argc) args.config_path = argv[i + 1];
    if (std::strcmp(argv[i], "--offline") == 0) args.offline = true;
    if (std::strcmp(argv[i], "--verbose") == 0) args.verbose = true;
    if (std::strcmp(argv[i], "--until-caught-up") == 0) args.until_caught_up = true;
    if (std::strcmp(argv[i], "--static-sizing") == 0) args.static_sizing = true;
    if (std::strcmp(argv[i], "--admin-port") == 0 && i + 1 < argc) {
      args.admin_port = static_cast<std::uint16_t>(std::strtoul(argv[i + 1], nullptr, 10));
    }
    if (std::strcmp(argv[i], "--resume") == 0) args.resume = true;
    if (std::strcmp(argv[i], "--no-lock") == 0) args.no_lock = true;
    if (std::strcmp(argv[i], "--dry-run") == 0) args.dry_run = true;
    if (std::strcmp(argv[i], "--workers") == 0 && i + 1 < argc) {
      args.workers = static_cast<int>(std::strtol(argv[i + 1], nullptr, 10));
    }
    if (std::strcmp(argv[i], "--rows-per-partition") == 0 && i + 1 < argc) {
      args.rows_per_partition = std::strtoull(argv[i + 1], nullptr, 10);
    }
    if (std::strcmp(argv[i], "--stop-after-rows") == 0 && i + 1 < argc) {
      args.stop_after_rows = std::strtoull(argv[i + 1], nullptr, 10);
    }
    if (std::strcmp(argv[i], "--table") == 0 && i + 1 < argc) args.table = argv[i + 1];
    if (std::strcmp(argv[i], "--drop-replaced") == 0) args.drop_replaced = true;
    if (std::strcmp(argv[i], "--max-rounds") == 0 && i + 1 < argc) {
      args.max_rounds = static_cast<int>(std::strtol(argv[i + 1], nullptr, 10));
    }
    if (std::strcmp(argv[i], "--right-table") == 0 && i + 1 < argc) args.right_table = argv[i + 1];
    if (std::strcmp(argv[i], "--left") == 0 && i + 1 < argc) args.left_uri = argv[i + 1];
    if (std::strcmp(argv[i], "--right") == 0 && i + 1 < argc) args.right_uri = argv[i + 1];
    if (std::strcmp(argv[i], "--side") == 0 && i + 1 < argc) args.side = argv[i + 1];
    if (std::strcmp(argv[i], "--json") == 0) args.json = true;
    if (std::strcmp(argv[i], "--list") == 0) args.list = true;
    if (std::strcmp(argv[i], "--force") == 0) args.force = true;
    if (std::strcmp(argv[i], "--explain") == 0) args.explain = true;
    if (std::strcmp(argv[i], "--print-sql") == 0) args.print_sql = true;
    if (std::strcmp(argv[i], "--keyless") == 0) args.keyless = true;
    if (std::strcmp(argv[i], "--out") == 0 && i + 1 < argc) args.out_path = argv[i + 1];
    if (std::strcmp(argv[i], "--out-format") == 0 && i + 1 < argc) args.out_format = argv[i + 1];
    if (std::strcmp(argv[i], "--all") == 0) args.show_all_columns = true;
    if (std::strcmp(argv[i], "--json-mode") == 0 && i + 1 < argc) {
      args.json_as_text = std::strcmp(argv[i + 1], "text") == 0;
    }
    if (std::strcmp(argv[i], "--float-digits") == 0 && i + 1 < argc) {
      args.float_places = static_cast<int>(std::strtol(argv[i + 1], nullptr, 10));
    }
    if (std::strcmp(argv[i], "--char-padding") == 0 && i + 1 < argc) {
      args.keep_char_padding = std::strcmp(argv[i + 1], "keep") == 0;
    }
    if (std::strcmp(argv[i], "--adopt-schema") == 0 && i + 1 < argc) {
      args.adopt_schema = argv[i + 1];
    }
    if (std::strcmp(argv[i], "--resume-from") == 0 && i + 1 < argc) args.resume_from = argv[i + 1];
    if (std::strcmp(argv[i], "--key-range") == 0 && i + 1 < argc) args.key_range = argv[i + 1];
    if (std::strcmp(argv[i], "--emit-repair-sql") == 0) {
      args.emit_repair_sql = true;
      // The repair needs per-column values, which only the second pass has.
      args.explain = true;
    }
    if (std::strcmp(argv[i], "--spill-dir") == 0 && i + 1 < argc) args.spill_dir = argv[i + 1];
    if (std::strcmp(argv[i], "--spill-budget") == 0 && i + 1 < argc) {
      args.spill_budget = std::strtoull(argv[i + 1], nullptr, 10);
    }
    if (std::strcmp(argv[i], "--max-diffs") == 0 && i + 1 < argc) {
      args.max_diffs = std::strtoull(argv[i + 1], nullptr, 10);
    }
    if (std::strcmp(argv[i], "--page") == 0 && i + 1 < argc) {
      args.page = std::strtoull(argv[i + 1], nullptr, 10);
    }
    if (std::strcmp(argv[i], "--where") == 0 && i + 1 < argc) args.where = argv[i + 1];
    if (std::strcmp(argv[i], "--recheck") == 0) args.recheck_after = 0;
    if (std::strcmp(argv[i], "--at-rest") == 0) args.at_rest = true;
    if (std::strcmp(argv[i], "--no-consistent-scan") == 0) args.no_consistent_scan = true;
    // `--on-lag <policy>` rather than a bare flag: DESIGN §17.7 names it that way, and
    // "fail" is the obvious next policy — a boolean would have to be replaced rather
    // than extended. The value is validated where recon runs, because `parse_args`
    // returns an Args and has nowhere to report a bad one.
    if (std::strcmp(argv[i], "--on-lag") == 0 && i + 1 < argc) args.on_lag = argv[i + 1];
    if (std::strcmp(argv[i], "--lag-timeout") == 0 && i + 1 < argc) {
      args.lag_timeout = static_cast<int>(std::strtol(argv[i + 1], nullptr, 10));
    }
    if (std::strcmp(argv[i], "--recheck-after") == 0 && i + 1 < argc) {
      args.recheck_after = static_cast<int>(std::strtol(argv[i + 1], nullptr, 10));
    }
    if (std::strcmp(argv[i], "--state") == 0 && i + 1 < argc) args.state_path = argv[i + 1];
    if (std::strcmp(argv[i], "--listen") == 0 && i + 1 < argc) args.bind_address = argv[i + 1];
    if (std::strcmp(argv[i], "--token") == 0 && i + 1 < argc) args.token = argv[i + 1];
    if (std::strcmp(argv[i], "--host") == 0 && i + 1 < argc) args.host = argv[i + 1];
    if (std::strcmp(argv[i], "--port") == 0 && i + 1 < argc) {
      args.control_port = static_cast<std::uint16_t>(std::strtoul(argv[i + 1], nullptr, 10));
    }
    if (std::strcmp(argv[i], "--stop-jobs") == 0) args.stop_jobs_on_exit = true;
    if (std::strcmp(argv[i], "--pipeline") == 0 && i + 1 < argc) args.pipeline = argv[i + 1];
  }
  // A token on the command line is visible in `ps` to every user on the box, so
  // the environment variable is the documented way and takes over when no flag
  // is given.
  if (args.token.empty()) {
    if (const char* env = std::getenv("LB_CONTROL_TOKEN"); env != nullptr) args.token = env;
  }
  return args;
}

lb::control::ClientOptions client_options(const Args& args) {
  lb::control::ClientOptions o;
  o.host = args.host;
  o.port = args.control_port;
  o.token = args.token;
  o.json = args.json;
  return o;
}

lb::recon::Options recon_options(const Args& args) {
  lb::recon::Options o;
  o.table = args.table;
  o.right_table = args.right_table;
  o.left_uri = args.left_uri;
  o.right_uri = args.right_uri;
  o.side = args.side == "right" ? lb::recon::Side::right : lb::recon::Side::left;
  o.json = args.json;
  o.list = args.list;
  o.force = args.force;
  o.explain = args.explain;
  o.print_sql = args.print_sql;
  o.keyless = args.keyless;
  o.out_path = args.out_path;
  o.out_format = args.out_format;
  o.show_all_columns = args.show_all_columns;
  o.json_as_text = args.json_as_text;
  o.float_places = args.float_places;
  o.keep_char_padding = args.keep_char_padding;
  o.adopt_schema = args.adopt_schema;
  o.resume_from = args.resume_from;
  o.key_range = args.key_range;
  o.emit_repair_sql = args.emit_repair_sql;
  o.spill_dir = args.spill_dir;
  o.spill_budget = args.spill_budget;
  o.max_diffs = args.max_diffs;
  o.page = args.page > 0 ? args.page : 10000;
  o.where = args.where;
  o.recheck_after = args.recheck_after;
  o.at_rest = args.at_rest;
  o.on_lag_recheck = args.on_lag == "recheck";
  o.lag_timeout = args.lag_timeout;
  o.consistent_scan = !args.no_consistent_scan;
  return o;
}

int cmd_snapshot(const Args& args) {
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

  lb::SnapshotOptions opts;
  opts.verbose = args.verbose;
  opts.resume = args.resume;
  opts.no_lock = args.no_lock;
  if (args.workers > 0) opts.workers = args.workers;
  if (args.rows_per_partition > 0) opts.rows_per_partition = args.rows_per_partition;

  auto stats = lb::source::ops_for(cfg->source_kind).snapshot(*cfg, opts, g_stop);
  if (!stats) {
    std::fprintf(stderr, "[%s] %s\n", std::string(lb::to_string(stats.error().cls)).c_str(),
                 stats.error().message.c_str());
    return lb::exit_code(stats.error().cls);
  }
  std::printf("partitions=%zu copied=%zu skipped=%zu rows=%llu consistent_point=%s\n",
              stats->partitions_total, stats->partitions_done, stats->partitions_skipped,
              static_cast<unsigned long long>(stats->rows_copied),
              stats->consistent_point_text.empty()
                  ? stats->consistent_point.to_string().c_str()
                  : stats->consistent_point_text.c_str());
  return 0;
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
  opts.static_sizing = args.static_sizing;
  opts.admin_port = args.admin_port;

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

int cmd_resync(const Args& args) {
  auto cfg = lb::Config::load(args.config_path);
  if (!cfg) {
    std::fprintf(stderr, "config: %s\n", cfg.error().message.c_str());
    return lb::exit_code(cfg.error().cls);
  }
  if (auto ok = cfg->validate(); !ok) {
    std::fprintf(stderr, "config: %s\n", ok.error().message.c_str());
    return lb::exit_code(ok.error().cls);
  }
  if (args.table.empty()) {
    std::fprintf(stderr, "resync: --table schema.name is required\n");
    return lb::exit_code(lb::ErrorClass::config);
  }
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);

  lb::ResyncOptions opts;
  opts.table = args.table;
  opts.verbose = args.verbose;
  opts.dry_run = args.dry_run;
  opts.drop_replaced = args.drop_replaced;
  opts.no_lock = args.no_lock;
  if (args.workers > 0) opts.workers = args.workers;
  if (args.rows_per_partition > 0) opts.rows_per_partition = args.rows_per_partition;
  if (args.max_rounds > 0) opts.max_rounds = args.max_rounds;

  auto stats = lb::source::ops_for(cfg->source_kind).resync(*cfg, opts, g_stop);
  if (!stats) {
    std::fprintf(stderr, "[%s] %s\n", std::string(lb::to_string(stats.error().cls)).c_str(),
                 stats.error().message.c_str());
    return lb::exit_code(stats.error().cls);
  }
  if (args.dry_run) return 0;
  std::printf("resynced %s: rows=%llu rounds=%d shadow_point=%s swapped_at=%s\n",
              args.table.c_str(), static_cast<unsigned long long>(stats->rows_copied),
              stats->rounds, stats->shadow_point.to_string().c_str(),
              stats->swapped_at.to_string().c_str());
  if (!stats->replaced_table.empty()) {
    // Invariant 6: the old table is the operator's, not ours to delete.
    std::printf("the table it replaced is kept as %s\n  drop it with: DROP TABLE %s;\n",
                stats->replaced_table.c_str(), stats->replaced_table.c_str());
  }
  return 0;
}

std::expected<lb::Config, int> load_config(const Args& args) {
  auto cfg = lb::Config::load(args.config_path);
  if (!cfg) {
    std::fprintf(stderr, "config: %s\n", cfg.error().message.c_str());
    return std::unexpected(lb::exit_code(cfg.error().cls));
  }
  if (auto ok = cfg->validate(); !ok) {
    std::fprintf(stderr, "config: %s\n", ok.error().message.c_str());
    return std::unexpected(lb::exit_code(ok.error().cls));
  }
  return *cfg;
}

int cmd_setup_source(const Args& args) {
  auto cfg = load_config(args);
  if (!cfg) return cfg.error();
  auto result = lb::source::ops_for(cfg->source_kind).setup(*cfg, args.dry_run);
  if (!result) {
    std::fprintf(stderr, "[%s] %s\n", std::string(lb::to_string(result.error().cls)).c_str(),
                 result.error().message.c_str());
    return lb::exit_code(result.error().cls);
  }
  if (result->actions.empty()) {
    std::puts("publication already matches [tables]; nothing to do");
    return 0;
  }
  for (const auto& a : result->actions) {
    std::printf("%s %s\n     -- %s\n", a.applied ? "[applied]" : "[dry-run]", a.sql.c_str(),
                a.reason.c_str());
  }
  if (result->dry_run) std::puts("\nnothing was changed (--dry-run); rerun without it to apply");
  return 0;
}

int cmd_status(const Args& args) {
  auto cfg = load_config(args);
  if (!cfg) return cfg.error();
  auto st = lb::source::ops_for(cfg->source_kind).status(*cfg);
  if (!st) {
    std::fprintf(stderr, "[%s] %s\n", std::string(lb::to_string(st.error().cls)).c_str(),
                 st.error().message.c_str());
    return lb::exit_code(st.error().cls);
  }
  std::printf("pipeline           %s\n", cfg->pipeline_id().c_str());
  if (st->source == lb::SourceKind::postgres) {
    // Postgres keeps its exact wording: rigs grep these literals, and the slot's own
    // vocabulary (restart_lsn, confirmed_flush, wal_status) is what an operator will
    // cross-check against pg_replication_slots.
    std::printf("slot               %s%s%s\n",
                st->slot_exists ? "present" : "MISSING",
                st->slot_exists ? (st->slot_active ? ", active" : ", idle") : "",
                st->wal_status.empty() ? "" : (", wal_status=" + st->wal_status).c_str());
    if (!st->invalidation_reason.empty()) {
      std::printf("invalidated        %s\n", st->invalidation_reason.c_str());
    }
    std::printf("published tables   %zu\n", st->published_tables);
    std::printf("source WAL end     %s\n", st->current_wal_end.to_string().c_str());
    std::printf("slot restart_lsn   %s (retaining %s)\n", st->restart_lsn.to_string().c_str(),
                lb::human_bytes(st->retained_wal_bytes).c_str());
    std::printf("confirmed_flush    %s\n", st->confirmed_flush_lsn.to_string().c_str());
  } else {
    // Every other source reports the same four facts under its own name. Reusing
    // "slot" and "restart_lsn" here would be actively misleading: nothing is reserved
    // on our behalf, which is the single most important operational difference.
    std::printf("%-18s %s\n", st->capture_label.c_str(), st->capture_state.c_str());
    if (!st->invalidation_reason.empty()) {
      std::printf("unusable           %s\n", st->invalidation_reason.c_str());
    }
    std::printf("selected tables    %zu\n", st->published_tables);
    std::printf("source log end     %s\n", st->source_end_text.c_str());
    std::printf("oldest available   %s\n", st->capture_floor_text.c_str());
    std::printf("source retains     %s\n", lb::human_bytes(st->retained_wal_bytes).c_str());
  }
  std::printf("sink               %s\n", st->sink_reachable ? "reachable" : "UNREACHABLE");
  std::printf("sink watermark     %s\n",
              st->source == lb::SourceKind::postgres ? st->sink_watermark.to_string().c_str()
                                                     : st->sink_watermark_text.c_str());
  std::printf("lag                %s\n", lb::human_bytes(st->lag_bytes).c_str());
  if (st->snapshot_partitions_done > 0) {
    std::printf("snapshot           %llu partition(s) complete\n",
                static_cast<unsigned long long>(st->snapshot_partitions_done));
  }
  return 0;
}

int cmd_doctor(const Args& args) {
  auto cfg = load_config(args);
  if (!cfg) return cfg.error();
  auto st = lb::source::ops_for(cfg->source_kind).status(*cfg);
  if (!st) {
    std::fprintf(stderr, "[%s] %s\n", std::string(lb::to_string(st.error().cls)).c_str(),
                 st.error().message.c_str());
    return lb::exit_code(st.error().cls);
  }
  const auto findings = lb::diagnose(*st);
  int worst = 0;
  for (const auto& f : findings) {
    const char* tag = f.severity == lb::Severity::critical  ? "CRITICAL"
                      : f.severity == lb::Severity::warning ? "WARNING "
                                                            : "OK      ";
    std::printf("\n[%s] %s\n", tag, f.title.c_str());
    if (!f.detail.empty()) std::printf("         %s\n", f.detail.c_str());
    if (!f.remediation.empty()) std::printf("   fix:  %s\n", f.remediation.c_str());
    if (f.severity == lb::Severity::critical) worst = 2;
    else if (f.severity == lb::Severity::warning && worst < 1) worst = 1;
  }
  std::printf("\n");
  return worst == 2 ? lb::exit_code(lb::ErrorClass::slot) : 0;
}

// Reconciliation is the one verb family that can run with no config file at all:
// two URIs are a complete description of what to compare. Anything less falls
// back to the configured pipeline, where the source is the left and the sink the
// right.
std::expected<lb::Config, int> load_config_for_recon(const Args& args, bool fully_specified) {
  auto cfg = lb::Config::load(args.config_path);
  if (!cfg) {
    if (fully_specified) return lb::Config{};
    std::fprintf(stderr, "config: %s\n", cfg.error().message.c_str());
    std::fprintf(stderr,
                 "  (or give both endpoints inline: --left <uri> --right <uri>)\n");
    return std::unexpected(lb::exit_code(cfg.error().cls));
  }
  // Deliberately not validate()d: recon reads, so a config with no sink or an
  // unparsable memory limit is still a perfectly good description of a source.
  return *cfg;
}

int cmd_inspect(const Args& args) {
  // Only the side being inspected has to be reachable, so only its URI counts
  // towards "needs no config file".
  const bool specified =
      args.side == "right" ? !args.right_uri.empty() : !args.left_uri.empty();
  auto cfg = load_config_for_recon(args, specified);
  if (!cfg) return cfg.error();
  return lb::recon::run_inspect(*cfg, recon_options(args));
}

int cmd_recon(const Args& args) {
  // A misspelt policy must not read as "no policy". `--on-lag rechek` silently
  // disabling the wait would leave lag reported as drift, which is the false
  // positive this whole feature exists to remove.
  if (!args.on_lag.empty() && args.on_lag != "recheck" && args.on_lag != "ignore") {
    std::fprintf(stderr, "unknown --on-lag policy '%s' (recheck, ignore)\n",
                 args.on_lag.c_str());
    return lb::exit_code(lb::ErrorClass::config);
  }
  if (args.subcommand.empty() || args.subcommand == "schema") {
    auto cfg = load_config_for_recon(args, !args.left_uri.empty() && !args.right_uri.empty());
    if (!cfg) return cfg.error();
    return lb::recon::run_schema_diff(*cfg, recon_options(args));
  }
  if (args.subcommand == "keys" || args.subcommand == "rows") {
    auto cfg = load_config_for_recon(args, !args.left_uri.empty() && !args.right_uri.empty());
    if (!cfg) return cfg.error();
    return lb::recon::run_data_compare(
        *cfg, recon_options(args),
        args.subcommand == "rows" ? lb::recon::Mode::rows : lb::recon::Mode::keys);
  }
  if (args.subcommand == "all") {
    // Stops at the first stage that makes the next one meaningless: a blocked
    // schema means the key columns are not agreed, and a key comparison that
    // finds nothing in common makes a row comparison pure noise.
    auto cfg = load_config_for_recon(args, !args.left_uri.empty() && !args.right_uri.empty());
    if (!cfg) return cfg.error();
    const int schema_code = lb::recon::run_schema_diff(*cfg, recon_options(args));
    if (schema_code == lb::exit_code(lb::ErrorClass::recon_incomparable) && !args.force) {
      return schema_code;
    }
    std::printf("\n");
    const int rows_code =
        lb::recon::run_data_compare(*cfg, recon_options(args), lb::recon::Mode::rows);
    return rows_code != 0 ? rows_code : schema_code;
  }
  if (args.subcommand == "metrics") {
    auto cfg = load_config_for_recon(args, !args.left_uri.empty() && !args.right_uri.empty());
    if (!cfg) return cfg.error();
    return lb::recon::run_metrics(*cfg, recon_options(args));
  }
  std::fprintf(stderr, "unknown recon mode '%s' (schema, keys, rows, metrics, all)\n",
               args.subcommand.c_str());
  return lb::exit_code(lb::ErrorClass::config);
}

int cmd_check(const Args& args) {
  std::printf("lightbytes check — config: %s\n\n", args.config_path.c_str());

  auto cfg = lb::Config::load(args.config_path);
  if (!cfg) {
    std::printf("  [FAIL] %-42s %s\n", "config parses", cfg.error().message.c_str());
    return lb::exit_code(cfg.error().cls);
  }
  std::printf("  [PASS] %-42s\n", "config parses");

  const auto results = lb::source::ops_for(cfg->source_kind).preflight(*cfg, args.offline);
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
  // Before any HttpClient exists: curl's lazy init is not thread-safe.
  lb::net::global_init();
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
  if (args.command == "snapshot") {
    return cmd_snapshot(args);
  }
  if (args.command == "resync") {
    return cmd_resync(args);
  }
  if (args.command == "status") {
    return cmd_status(args);
  }
  if (args.command == "doctor") {
    return cmd_doctor(args);
  }
  if (args.command == "setup-source") {
    return cmd_setup_source(args);
  }
  if (args.command == "inspect") {
    return cmd_inspect(args);
  }
  if (args.command == "recon") {
    return cmd_recon(args);
  }
  if (args.command == "serve") {
    std::signal(SIGINT, on_signal);
    std::signal(SIGTERM, on_signal);
    lb::control::ServeOptions opts;
    opts.state_path = args.state_path;
    opts.port = args.control_port;
    opts.bind_address = args.bind_address;
    opts.token = args.token;
    opts.verbose = args.verbose;
    opts.stop_jobs_on_exit = args.stop_jobs_on_exit;
    return lb::control::run_serve(opts, g_stop);
  }
  if (args.command == "pipelines") {
    return lb::control::cmd_pipelines(client_options(args));
  }
  if (args.command == "jobs") {
    return lb::control::cmd_jobs(client_options(args), args.rest);
  }
  if (args.command == "start") {
    // `lightbytes start <pipeline> [verb]`, defaulting to the streaming verb —
    // "start a pipeline" means `run` to everyone who types it.
    if (args.rest.empty()) {
      std::fprintf(stderr, "start: which pipeline? usage: lightbytes start <pipeline> [verb]\n");
      return lb::exit_code(lb::ErrorClass::config);
    }
    const std::string verb = args.rest.size() > 1 ? args.rest[1] : "run";
    return lb::control::cmd_job_start(client_options(args), args.rest[0], verb, args.table);
  }
  if (args.command == "stop") {
    if (args.rest.empty()) {
      std::fprintf(stderr, "stop: which job? usage: lightbytes stop <job-id>\n");
      return lb::exit_code(lb::ErrorClass::config);
    }
    return lb::control::cmd_job_stop(client_options(args), args.rest[0]);
  }
  if (args.command == "cutover") {
    std::fprintf(stderr, "lightbytes %s: not implemented yet (M0 harness)\n",
                 args.command.c_str());
    return lb::exit_code(lb::ErrorClass::internal);
  }
  std::fprintf(stderr, "unknown command '%s'\n\n", args.command.c_str());
  print_usage();
  return lb::exit_code(lb::ErrorClass::config);
}
