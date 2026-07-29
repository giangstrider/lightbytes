#pragma once

#include <cstdint>
#include <expected>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "lb/error.hpp"

struct sqlite3;

namespace lb::control {

// Control-plane state: which pipelines are registered, what jobs have run, and
// what they printed.
//
// NOTHING HERE IS AUTHORITATIVE. DESIGN §13 admits SQLite on exactly one
// condition — "scratch state, non-authoritative only" — and this is what that
// means in practice: no watermark, no position, no slot state, no partition
// ledger, ever. Invariant 1 makes the destination the sole authority on what has
// durably been applied, so every replication fact the dashboard shows is read
// live from the destination on the request that shows it. Delete this file and
// you lose history and registrations; you do not lose correctness, and a restart
// re-derives everything that matters.
//
// The temptation this banner exists to refuse is caching a position here to make
// the dashboard quicker. A stale copy of a watermark is worse than no watermark,
// because it is a number a human can read and believe.

enum class JobState : std::uint8_t {
  running,    // we started it and have not reaped it
  exited,     // it terminated on its own; exit_code is set
  signalled,  // a signal killed it; term_signal is set
  orphaned,   // serve died while it ran, and its outcome is unknowable
};

std::string_view to_string(JobState s);
std::optional<JobState> job_state_from(std::string_view s);

enum class LogStream : std::uint8_t { out, err };

struct PipelineRow {
  std::int64_t id = 0;
  std::string name;
  // One or the other. A path is re-read on each job launch, so editing the file
  // takes effect without re-registering; inline TOML is written to a temporary
  // file at launch, for a pipeline created entirely through the dashboard.
  std::string config_path;
  std::string config_toml;
  std::int64_t created_at = 0;
};

struct JobRow {
  std::int64_t id = 0;
  std::int64_t pipeline_id = 0;
  std::string verb;       // "run", "snapshot", "resync", "check", "recon", ...
  std::string argv_json;  // the exact argv, as a JSON array, for the audit trail
  JobState state = JobState::running;
  int pid = 0;
  std::int64_t started_at = 0;
  // The OS's own start time for `pid`, in whatever unit the platform reports.
  // Stored beside the pid because a pid alone does not identify a process: after
  // a reboot the number is reused, and re-adopting whoever inherited it is how a
  // supervisor comes to report a stranger's process as its own running job.
  std::uint64_t pid_start_tick = 0;
  std::optional<std::int64_t> ended_at;
  std::optional<int> exit_code;
  std::optional<int> term_signal;
  bool stop_requested = false;
};

struct JobOutcome {
  JobState state = JobState::exited;
  std::optional<int> exit_code;
  std::optional<int> term_signal;
};

struct JobQuery {
  std::optional<std::int64_t> pipeline_id;
  std::optional<JobState> state;
  int limit = 100;
};

struct LogLine {
  std::int64_t seq = 0;
  LogStream stream = LogStream::out;
  std::string line;
};

// A reconciliation job's result, kept beside the job that produced it.
struct ReconRow {
  std::int64_t job_id = 0;
  std::string mode;  // "schema", "keys", "rows", "metrics", "all"
  std::string left_uri;
  std::string right_uri;
  std::string table_name;
  // "clean", "mismatch" or "incomparable", from exit codes 0/21/22. Kept apart
  // deliberately: DESIGN §17.9 is explicit that "found differences" and "could
  // not tell you" are different alerts, and a surface that collapses them will
  // treat the second as the first exactly once.
  std::string verdict;
  std::string findings_json;
};

class Store {
 public:
  // Creates the database and its schema if absent, migrates it if older. The
  // directory must already exist.
  static std::expected<Store, Error> open(const std::string& path);

  Store(Store&&) noexcept;
  Store& operator=(Store&&) noexcept;
  Store(const Store&) = delete;
  Store& operator=(const Store&) = delete;
  ~Store();

  int schema_version() const;

  // Settings.
  std::expected<void, Error> put_setting(std::string_view key, std::string_view value);
  std::expected<std::optional<std::string>, Error> setting(std::string_view key) const;
  std::expected<std::vector<std::pair<std::string, std::string>>, Error> settings() const;

  // Pipelines. Registering an existing name updates it rather than failing: the
  // dashboard's "save" and "create" are the same gesture.
  std::expected<std::int64_t, Error> put_pipeline(const PipelineRow& row);
  std::expected<std::vector<PipelineRow>, Error> pipelines() const;
  std::expected<std::optional<PipelineRow>, Error> pipeline(std::int64_t id) const;
  std::expected<std::optional<PipelineRow>, Error> pipeline_by_name(std::string_view name) const;
  std::expected<void, Error> delete_pipeline(std::int64_t id);

  // Jobs. `begin_job` records the intent before the fork, so a crash between the
  // two leaves a visible job with no pid rather than an invisible process.
  std::expected<std::int64_t, Error> begin_job(const JobRow& row);
  std::expected<void, Error> record_pid(std::int64_t job_id, int pid, std::uint64_t start_tick);
  std::expected<void, Error> finish_job(std::int64_t job_id, const JobOutcome& outcome);
  std::expected<void, Error> mark_stop_requested(std::int64_t job_id);
  std::expected<std::vector<JobRow>, Error> jobs(const JobQuery& q) const;
  std::expected<std::optional<JobRow>, Error> job(std::int64_t job_id) const;
  // Every job still marked running, whether or not its process still exists.
  // What `serve` reconciles against the OS at startup.
  std::expected<std::vector<JobRow>, Error> running_jobs() const;

  // Output. Capped per job: a `run` job is unbounded in time, so its log is
  // unbounded in size, and the control plane must not be the thing that fills
  // the disk. Oldest lines are dropped.
  static constexpr int kDefaultLogCap = 5000;
  std::expected<void, Error> append_log(std::int64_t job_id, LogStream stream,
                                        std::string_view line, int cap = kDefaultLogCap);
  std::expected<std::vector<LogLine>, Error> log(std::int64_t job_id, std::int64_t after_seq,
                                                 int limit) const;

  // Reconciliation results.
  std::expected<void, Error> put_recon(const ReconRow& row);
  std::expected<std::optional<ReconRow>, Error> recon(std::int64_t job_id) const;

 private:
  Store() = default;

  // One connection behind one mutex. The supervisor's log readers write from
  // their own threads while the HTTP thread reads, and the volumes here are
  // trivial — serialising them costs nothing and removes a class of bug that
  // would surface as an intermittent SQLITE_BUSY under load.
  mutable std::mutex mu_;
  sqlite3* db_ = nullptr;
  int schema_version_ = 0;
};

}  // namespace lb::control
