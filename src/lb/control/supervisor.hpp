#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <expected>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <vector>

#include "lb/control/store.hpp"
#include "lb/error.hpp"

namespace lb::control {

// Job supervision: `serve` runs the verbs as child processes rather than as
// threads of itself.
//
// The reason is blast radius. A pipeline that aborts, exhausts memory or is
// SIGKILLed must not take the control plane down with it — and hard-kill then
// resume is already the most exercised path in this project (invariant 5), so
// supervising processes reuses that recovery story instead of inventing a
// second one for threads. It also means the dashboard runs exactly the command
// an operator would have typed, which is the only way the two surfaces cannot
// drift apart.

// Absolute path of the running binary, from the OS rather than from argv[0].
// argv[0] is whatever the parent chose to pass and need not be a path at all;
// a job must be run by *this* build, not by whatever `lightbytes` resolves to
// on the server's PATH.
std::expected<std::string, Error> self_executable_path();

// The OS's own start time for `pid`, in platform-specific units, or nullopt if
// no such process exists.
//
// This exists because a pid does not identify a process. Pids are reused, and
// after a reboot they are reused from the beginning — so a supervisor that
// restarts and re-adopts every stored pid will eventually report a stranger's
// process as its own running job, and offer a button that kills it. The pair
// (pid, start tick) is what actually identifies a process, and both are stored.
std::optional<std::uint64_t> process_start_tick(int pid);

struct JobRequest {
  std::int64_t pipeline_id = 0;
  // The verb, then its flags: {"run", "--config", "/etc/x.toml"}. Never a shell
  // string — there is no shell anywhere in this path, so nothing here can be
  // made to mean something else by quoting.
  std::vector<std::string> argv;
};

// What a running job looks like from outside, without exposing the plumbing.
struct RunningJob {
  std::int64_t job_id = 0;
  std::int64_t pipeline_id = 0;
  int pid = 0;
  bool ours = false;  // false for a job adopted after a restart: observable, not reapable
};

class Supervisor {
 public:
  Supervisor(Store& store, std::string exe_path);
  ~Supervisor();
  Supervisor(const Supervisor&) = delete;
  Supervisor& operator=(const Supervisor&) = delete;

  // Decide what happened to every job the store still calls running, which is
  // the first thing `serve` must do: those rows were written by a previous
  // process that is no longer here to finish them.
  //
  // A job whose (pid, start tick) still matches a live process is adopted — but
  // only for observation. It was reparented to init when the previous `serve`
  // died, so waitpid() can never reap it and its exit status is gone for good;
  // it can still be watched and still be signalled. Everything else becomes
  // `orphaned`, which is the honest state: not "succeeded", not "failed", but
  // "ran, and nobody was left to see how it ended".
  std::expected<int, Error> reconcile(std::int64_t* adopted_out = nullptr);

  // Record the job, spawn it, and start reading its output. The row is written
  // before the fork, so a crash in between leaves a visible job with no pid
  // rather than a process nothing knows about.
  std::expected<std::int64_t, Error> start(const JobRequest& req);

  // SIGTERM now, SIGKILL after the grace period elapses in a later poll().
  // `run` treats SIGTERM as a clean stop, so the grace path is the normal one
  // and reaching SIGKILL is a fact worth seeing in the job's record.
  std::expected<void, Error> stop(std::int64_t job_id);

  // Reap whatever has finished and escalate whatever was asked to stop and has
  // not. Called from serve's loop; never blocks.
  void poll();

  std::vector<RunningJob> running() const;
  bool is_running(std::int64_t job_id) const;

  // Grace between SIGTERM and SIGKILL. A `run` job flushes its current batch
  // before exiting, so this is generous on purpose.
  void set_stop_grace(std::chrono::seconds g) { stop_grace_ = g; }

 private:
  struct Child;

  void finalize(std::unique_ptr<Child> child, const JobOutcome& outcome);

  Store& store_;
  std::string exe_path_;
  std::chrono::seconds stop_grace_{20};

  mutable std::mutex mu_;
  std::vector<std::unique_ptr<Child>> children_;
  // Adopted from a previous `serve`: watchable and signallable, never reapable.
  std::vector<RunningJob> adopted_;
};

}  // namespace lb::control
