#include "lb/control/supervisor.hpp"

#include <fcntl.h>
#include <poll.h>
#include <signal.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

#if defined(__APPLE__)
#include <mach-o/dyld.h>
#include <sys/sysctl.h>
#endif

#include <cerrno>
#include <cstring>
#include <fstream>
#include <sstream>
#include <thread>

extern char** environ;

namespace lb::control {

namespace {

// A line longer than this is flushed as-is rather than buffered further. A
// child that emits no newline at all — a progress bar written with \r, or a
// binary blob on stderr — must not be able to grow the reader's buffer without
// bound.
constexpr std::size_t kMaxLineBytes = 8192;

// How long to keep reading a job's pipes after the job itself has been reaped.
// Only reached when something other than the job still holds the write end —
// an orphaned grandchild — so it trades a bounded delay for the guarantee that
// a finished job is always reported as finished.
constexpr std::chrono::seconds kDrainGrace{2};

Error errno_error(ErrorClass cls, std::string_view what) {
  return Error{cls, std::string(what) + ": " + std::strerror(errno)};
}

void set_cloexec(int fd) {
  const int flags = ::fcntl(fd, F_GETFD);
  if (flags >= 0) ::fcntl(fd, F_SETFD, flags | FD_CLOEXEC);
}

// Reads both pipes until each reaches EOF, splitting on newlines and recording
// which stream every line came from. One thread polling two descriptors rather
// than a thread per descriptor: the ordering between the two is not meaningful
// anyway (they are separate pipes), and halving the thread count halves what a
// hung child can pin down.
void pump_output(Store& store, std::int64_t job_id, int out_fd, int err_fd,
                 std::atomic<bool>& done, std::atomic<bool>& give_up) {
  struct Chan {
    int fd;
    LogStream stream;
    std::string partial;
    bool open;
  };
  Chan chans[2] = {{out_fd, LogStream::out, {}, true}, {err_fd, LogStream::err, {}, true}};

  while ((chans[0].open || chans[1].open) && !give_up.load(std::memory_order_acquire)) {
    pollfd pfds[2];
    int idx[2];
    int n = 0;
    for (int i = 0; i < 2; ++i) {
      if (!chans[i].open) continue;
      pfds[n] = pollfd{.fd = chans[i].fd, .events = POLLIN, .revents = 0};
      idx[n] = i;
      ++n;
    }
    if (n == 0) break;

    const int rc = ::poll(pfds, static_cast<nfds_t>(n), 200);
    if (rc < 0) {
      if (errno == EINTR) continue;
      break;
    }
    if (rc == 0) continue;

    for (int k = 0; k < n; ++k) {
      if ((pfds[k].revents & (POLLIN | POLLHUP | POLLERR)) == 0) continue;
      Chan& c = chans[idx[k]];
      char buf[4096];
      const ssize_t got = ::read(c.fd, buf, sizeof(buf));
      if (got > 0) {
        c.partial.append(buf, static_cast<std::size_t>(got));
        std::size_t start = 0;
        for (std::size_t nl; (nl = c.partial.find('\n', start)) != std::string::npos;
             start = nl + 1) {
          (void)store.append_log(job_id, c.stream,
                                 std::string_view(c.partial).substr(start, nl - start));
        }
        c.partial.erase(0, start);
        while (c.partial.size() > kMaxLineBytes) {
          (void)store.append_log(job_id, c.stream,
                                 std::string_view(c.partial).substr(0, kMaxLineBytes));
          c.partial.erase(0, kMaxLineBytes);
        }
      } else if (got == 0) {
        c.open = false;  // EOF: the child closed it, or exited
      } else if (errno != EINTR && errno != EAGAIN) {
        c.open = false;
      }
    }
  }

  // A final line with no trailing newline is still a line — losing it would
  // most often lose the error message a job died printing.
  for (auto& c : chans) {
    if (!c.partial.empty()) (void)store.append_log(job_id, c.stream, c.partial);
  }
  done.store(true, std::memory_order_release);
}

}  // namespace

std::expected<std::string, Error> self_executable_path() {
#if defined(__APPLE__)
  std::uint32_t size = 0;
  _NSGetExecutablePath(nullptr, &size);
  std::string buf(size, '\0');
  if (_NSGetExecutablePath(buf.data(), &size) != 0) {
    return std::unexpected(Error{ErrorClass::internal, "cannot determine own executable path"});
  }
  buf.resize(std::strlen(buf.c_str()));
  char resolved[PATH_MAX];
  if (::realpath(buf.c_str(), resolved) != nullptr) return std::string(resolved);
  return buf;
#else
  std::string buf(4096, '\0');
  const ssize_t n = ::readlink("/proc/self/exe", buf.data(), buf.size() - 1);
  if (n <= 0) {
    return std::unexpected(errno_error(ErrorClass::internal, "readlink /proc/self/exe"));
  }
  buf.resize(static_cast<std::size_t>(n));
  return buf;
#endif
}

std::optional<std::uint64_t> process_start_tick(int pid) {
  if (pid <= 0) return std::nullopt;
#if defined(__APPLE__)
  int mib[4] = {CTL_KERN, KERN_PROC, KERN_PROC_PID, pid};
  struct kinfo_proc info {};
  std::size_t len = sizeof(info);
  if (::sysctl(mib, 4, &info, &len, nullptr, 0) != 0) return std::nullopt;
  // A pid with no process yields a successful call and a zero-length result,
  // not an error — checking only the return value would report every dead
  // process as alive.
  if (len == 0) return std::nullopt;
  const auto& tv = info.kp_proc.p_starttime;
  return static_cast<std::uint64_t>(tv.tv_sec) * 1000000ULL +
         static_cast<std::uint64_t>(tv.tv_usec);
#else
  std::ifstream in("/proc/" + std::to_string(pid) + "/stat");
  if (!in) return std::nullopt;
  std::string line;
  std::getline(in, line);
  // Field 2 is the executable name in parentheses and may itself contain both
  // spaces and parentheses, so the only safe anchor is the *last* ')'. Splitting
  // on whitespace from the start misreads every process whose name has a space.
  const auto close = line.rfind(')');
  if (close == std::string::npos) return std::nullopt;
  std::istringstream rest(line.substr(close + 1));
  std::string field;
  // After that ')' the next token is field 3, so starttime (field 22) is the
  // 20th token.
  for (int i = 0; i < 20; ++i) {
    if (!(rest >> field)) return std::nullopt;
  }
  errno = 0;
  const unsigned long long ticks = std::strtoull(field.c_str(), nullptr, 10);
  if (errno != 0) return std::nullopt;
  return static_cast<std::uint64_t>(ticks);
#endif
}

struct Supervisor::Child {
  std::int64_t job_id = 0;
  std::int64_t pipeline_id = 0;
  pid_t pid = -1;
  int out_fd = -1;
  int err_fd = -1;
  std::thread reader;
  std::atomic<bool> reader_done{false};
  // Tells the reader to stop waiting for EOF that may never come. See
  // `drain_until` below.
  std::atomic<bool> reader_give_up{false};
  bool reaped = false;
  JobOutcome outcome;
  std::optional<std::chrono::steady_clock::time_point> kill_after;
  // Set when the process is reaped. A pipe reaches EOF when the *last* writer
  // closes it, and a job's children inherit its stdout — so a grandchild that
  // outlives the job holds the pipe open for as long as it likes, and
  // finalising only on EOF would leave a dead job displayed as running for
  // exactly that long. Draining is bounded; the job's own exit is not in doubt.
  std::optional<std::chrono::steady_clock::time_point> drain_until;
  bool killed = false;

  ~Child() {
    if (reader.joinable()) reader.join();
    if (out_fd >= 0) ::close(out_fd);
    if (err_fd >= 0) ::close(err_fd);
  }
};

Supervisor::Supervisor(Store& store, std::string exe_path)
    : store_(store), exe_path_(std::move(exe_path)) {}

Supervisor::~Supervisor() {
  // Every reader thread blocks until its pipes reach EOF, and a job we are
  // deliberately leaving alive never gives them one — `serve` does not kill its
  // jobs on shutdown, which is the whole point of the adoption path. So ~Child's
  // join() would wait for a pipeline that intends to run for days.
  //
  // Telling the readers to stop first turns that into one poll tick. The jobs
  // themselves are untouched: they keep running, they keep their rows in the
  // store, and the next `serve` re-adopts them.
  std::lock_guard<std::mutex> lk(mu_);
  for (auto& c : children_) c->reader_give_up.store(true, std::memory_order_release);
  children_.clear();
}

std::expected<int, Error> Supervisor::reconcile(std::int64_t* adopted_out) {
  auto rows = store_.running_jobs();
  if (!rows) return std::unexpected(rows.error());

  int orphaned = 0;
  std::int64_t adopted = 0;
  for (const auto& row : *rows) {
    const auto tick = row.pid > 0 ? process_start_tick(row.pid) : std::nullopt;
    // Both halves must match. A live pid whose start time differs is a
    // different process that merely inherited the number — treating it as ours
    // would put a stranger in the job list and a kill button next to it.
    if (tick && *tick == row.pid_start_tick && row.pid_start_tick != 0) {
      std::lock_guard<std::mutex> lk(mu_);
      adopted_.push_back(RunningJob{row.id, row.pipeline_id, row.pid, /*ours=*/false});
      ++adopted;
      continue;
    }
    if (auto ok = store_.finish_job(row.id, JobOutcome{JobState::orphaned, std::nullopt,
                                                       std::nullopt});
        !ok) {
      return std::unexpected(ok.error());
    }
    ++orphaned;
  }
  if (adopted_out) *adopted_out = adopted;
  return orphaned;
}

std::expected<std::int64_t, Error> Supervisor::start(const JobRequest& req) {
  if (req.argv.empty()) {
    return std::unexpected(Error{ErrorClass::internal, "a job needs at least a verb"});
  }

  // The row goes in before the fork. If this process dies in the window that
  // follows, reconcile() finds a running job with pid 0 and calls it orphaned —
  // which is visible. The other order loses the process entirely.
  std::string argv_json = "[";
  for (std::size_t i = 0; i < req.argv.size(); ++i) {
    argv_json += (i ? ",\"" : "\"");
    for (const char ch : req.argv[i]) {
      if (ch == '"' || ch == '\\') argv_json += '\\';
      argv_json += ch;
    }
    argv_json += '"';
  }
  argv_json += "]";

  JobRow row;
  row.pipeline_id = req.pipeline_id;
  row.verb = req.argv.front();
  row.argv_json = argv_json;
  row.state = JobState::running;
  auto job_id = store_.begin_job(row);
  if (!job_id) return std::unexpected(job_id.error());

  int out_pipe[2] = {-1, -1};
  int err_pipe[2] = {-1, -1};
  auto fail = [&](Error e) -> std::expected<std::int64_t, Error> {
    for (int fd : {out_pipe[0], out_pipe[1], err_pipe[0], err_pipe[1]}) {
      if (fd >= 0) ::close(fd);
    }
    (void)store_.finish_job(*job_id, JobOutcome{JobState::exited, 1, std::nullopt});
    (void)store_.append_log(*job_id, LogStream::err, e.message);
    return std::unexpected(e);
  };

  if (::pipe(out_pipe) != 0) return fail(errno_error(ErrorClass::resource, "pipe"));
  if (::pipe(err_pipe) != 0) return fail(errno_error(ErrorClass::resource, "pipe"));
  set_cloexec(out_pipe[0]);
  set_cloexec(err_pipe[0]);

  posix_spawn_file_actions_t actions;
  posix_spawn_file_actions_init(&actions);
  // stdin from /dev/null: a supervised job must never be able to block waiting
  // for a terminal that is not there.
  posix_spawn_file_actions_addopen(&actions, STDIN_FILENO, "/dev/null", O_RDONLY, 0);
  posix_spawn_file_actions_adddup2(&actions, out_pipe[1], STDOUT_FILENO);
  posix_spawn_file_actions_adddup2(&actions, err_pipe[1], STDERR_FILENO);
  posix_spawn_file_actions_addclose(&actions, out_pipe[0]);
  posix_spawn_file_actions_addclose(&actions, err_pipe[0]);
  posix_spawn_file_actions_addclose(&actions, out_pipe[1]);
  posix_spawn_file_actions_addclose(&actions, err_pipe[1]);

  posix_spawnattr_t attr;
  posix_spawnattr_init(&attr);
  // Its own process group. A Ctrl-C in the terminal running `serve` then stops
  // `serve` alone, and every job ends because the supervisor decided so and
  // recorded it — not because a signal happened to reach the whole foreground
  // group behind its back.
  posix_spawnattr_setflags(&attr, POSIX_SPAWN_SETPGROUP);
  posix_spawnattr_setpgroup(&attr, 0);

  std::vector<char*> argv;
  argv.reserve(req.argv.size() + 2);
  argv.push_back(const_cast<char*>(exe_path_.c_str()));
  for (const auto& a : req.argv) argv.push_back(const_cast<char*>(a.c_str()));
  argv.push_back(nullptr);

  pid_t pid = -1;
  const int rc = ::posix_spawn(&pid, exe_path_.c_str(), &actions, &attr, argv.data(), environ);
  posix_spawn_file_actions_destroy(&actions);
  posix_spawnattr_destroy(&attr);

  if (rc != 0) {
    errno = rc;
    return fail(errno_error(ErrorClass::internal, "spawn " + exe_path_));
  }

  // The child holds its own copies now; keeping ours open would mean the reader
  // never sees EOF, because *we* would still be a writer on the pipe.
  ::close(out_pipe[1]);
  ::close(err_pipe[1]);

  const auto tick = process_start_tick(pid).value_or(0);
  if (auto ok = store_.record_pid(*job_id, pid, tick); !ok) return std::unexpected(ok.error());

  auto child = std::make_unique<Child>();
  child->job_id = *job_id;
  child->pipeline_id = req.pipeline_id;
  child->pid = pid;
  child->out_fd = out_pipe[0];
  child->err_fd = err_pipe[0];
  child->reader = std::thread(pump_output, std::ref(store_), *job_id, out_pipe[0], err_pipe[0],
                              std::ref(child->reader_done), std::ref(child->reader_give_up));

  std::lock_guard<std::mutex> lk(mu_);
  children_.push_back(std::move(child));
  return *job_id;
}

std::expected<void, Error> Supervisor::stop(std::int64_t job_id) {
  pid_t target = -1;
  {
    std::lock_guard<std::mutex> lk(mu_);
    for (auto& c : children_) {
      if (c->job_id != job_id || c->reaped) continue;
      target = c->pid;
      c->kill_after = std::chrono::steady_clock::now() + stop_grace_;
      break;
    }
    if (target < 0) {
      for (const auto& a : adopted_) {
        if (a.job_id == job_id) {
          target = a.pid;
          break;
        }
      }
    }
  }
  if (target < 0) {
    return std::unexpected(Error{ErrorClass::config, "job " + std::to_string(job_id) +
                                                         " is not running here"});
  }
  if (auto ok = store_.mark_stop_requested(job_id); !ok) return std::unexpected(ok.error());
  if (::kill(target, SIGTERM) != 0 && errno != ESRCH) {
    return std::unexpected(errno_error(ErrorClass::internal, "signal job"));
  }
  return {};
}

void Supervisor::poll() {
  std::vector<std::unique_ptr<Child>> finished;
  std::vector<std::pair<std::int64_t, JobOutcome>> adopted_done;
  {
    std::lock_guard<std::mutex> lk(mu_);
    const auto now = std::chrono::steady_clock::now();

    for (auto& c : children_) {
      if (!c->reaped) {
        int status = 0;
        const pid_t got = ::waitpid(c->pid, &status, WNOHANG);
        if (got == c->pid) {
          c->reaped = true;
          c->drain_until = now + kDrainGrace;
          if (WIFEXITED(status)) {
            c->outcome = JobOutcome{JobState::exited, WEXITSTATUS(status), std::nullopt};
          } else if (WIFSIGNALED(status)) {
            // No invented exit code. 128+signal is a shell convention, and a
            // job record that reports one is claiming waitpid said something it
            // did not.
            c->outcome = JobOutcome{JobState::signalled, std::nullopt, WTERMSIG(status)};
          } else {
            c->outcome = JobOutcome{JobState::exited, std::nullopt, std::nullopt};
          }
        } else if (c->kill_after && !c->killed && now >= *c->kill_after) {
          // The whole process group, not just the job. It ignored SIGTERM, so
          // "stopped" has to mean stopped — leaving its children behind would
          // hand back a pipeline that is half shut down, and each job was put
          // in its own group at spawn precisely so this can be said exactly.
          if (::kill(-c->pid, SIGKILL) != 0) ::kill(c->pid, SIGKILL);
          c->killed = true;
        }
      }
    }

    // Finalise once the reader has seen EOF — so the last lines a job printed,
    // usually the ones explaining why it stopped, are stored before the job is
    // marked finished — or once the drain grace expires, whichever comes first.
    // Deferring to the next poll rather than joining here keeps a slow reader
    // from stalling serve's whole loop.
    for (auto& c : children_) {
      if (c->reaped && !c->reader_done.load(std::memory_order_acquire) && c->drain_until &&
          now >= *c->drain_until) {
        c->reader_give_up.store(true, std::memory_order_release);
      }
    }
    for (auto it = children_.begin(); it != children_.end();) {
      if ((*it)->reaped && (*it)->reader_done.load(std::memory_order_acquire)) {
        finished.push_back(std::move(*it));
        it = children_.erase(it);
      } else {
        ++it;
      }
    }

    for (auto it = adopted_.begin(); it != adopted_.end();) {
      if (process_start_tick(it->pid).has_value()) {
        ++it;
        continue;
      }
      // It was never our child, so its exit status went to init and is gone.
      // "Orphaned" is the whole truth available.
      adopted_done.emplace_back(it->job_id,
                                JobOutcome{JobState::orphaned, std::nullopt, std::nullopt});
      it = adopted_.erase(it);
    }
  }

  for (auto& c : finished) {
    const auto outcome = c->outcome;
    finalize(std::move(c), outcome);
  }
  for (const auto& [job_id, outcome] : adopted_done) {
    (void)store_.finish_job(job_id, outcome);
  }
}

void Supervisor::finalize(std::unique_ptr<Child> child, const JobOutcome& outcome) {
  if (child->reader.joinable()) child->reader.join();
  (void)store_.finish_job(child->job_id, outcome);
}

std::vector<RunningJob> Supervisor::running() const {
  std::lock_guard<std::mutex> lk(mu_);
  std::vector<RunningJob> out;
  out.reserve(children_.size() + adopted_.size());
  for (const auto& c : children_) {
    if (!c->reaped) out.push_back(RunningJob{c->job_id, c->pipeline_id, c->pid, /*ours=*/true});
  }
  out.insert(out.end(), adopted_.begin(), adopted_.end());
  return out;
}

bool Supervisor::is_running(std::int64_t job_id) const {
  std::lock_guard<std::mutex> lk(mu_);
  for (const auto& c : children_) {
    if (c->job_id == job_id && !c->reaped) return true;
  }
  for (const auto& a : adopted_) {
    if (a.job_id == job_id) return true;
  }
  return false;
}

}  // namespace lb::control
