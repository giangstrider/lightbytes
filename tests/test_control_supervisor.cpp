#include "lb/control/supervisor.hpp"

#include <signal.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <string>
#include <thread>

#include "lb/control/store.hpp"
#include "lb_test.hpp"

namespace {

using namespace lb;
using namespace lb::control;

std::string fresh_db(const char* name) {
  const auto path = std::filesystem::temp_directory_path() / name;
  std::error_code ec;
  std::filesystem::remove(path, ec);
  std::filesystem::remove(path.string() + "-wal", ec);
  std::filesystem::remove(path.string() + "-shm", ec);
  return path.string();
}

std::int64_t a_pipeline(Store& s, const char* name = "test") {
  PipelineRow p;
  p.name = name;
  auto id = s.put_pipeline(p);
  LB_CHECK(id.has_value());
  return id.value_or(0);
}

// Real processes, not mocks. What is being tested here is the interaction with
// waitpid, pipes and signals — a fake of those would only assert that the fake
// behaves as imagined, which is the failure mode this project keeps hitting.
JobRequest sh(std::int64_t pipeline_id, const std::string& script) {
  return JobRequest{pipeline_id, {"-c", script}};
}

// Drives poll() until the job leaves the running state. Returns the final row,
// or nullopt on timeout — never sleeps blindly for "long enough".
std::optional<JobRow> await_job(Supervisor& sup, Store& store, std::int64_t job_id,
                                std::chrono::milliseconds budget = std::chrono::seconds(10)) {
  const auto deadline = std::chrono::steady_clock::now() + budget;
  while (std::chrono::steady_clock::now() < deadline) {
    sup.poll();
    auto row = store.job(job_id);
    if (row && row->has_value() && (*row)->state != JobState::running) return **row;
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return std::nullopt;
}

// Waits for a job to print a specific line.
//
// This exists because "the process exists" and "the process is ready" are not
// the same fact, and signalling between them tests something else entirely.
// posix_spawn returns as soon as the child is created; a shell asked to install
// a trap has not installed it yet at that moment, so a SIGTERM arriving in that
// window is handled by the *default* disposition and kills it. That is a real
// property of signals, not a quirk — it applies to `lightbytes run` too, whose
// handler is installed a few statements into main(). Every test below that
// signals a job therefore waits for the job to say it is ready first.
bool await_line(Supervisor& sup, Store& store, std::int64_t job_id, std::string_view want,
                std::chrono::milliseconds budget = std::chrono::seconds(10)) {
  const auto deadline = std::chrono::steady_clock::now() + budget;
  while (std::chrono::steady_clock::now() < deadline) {
    sup.poll();
    if (auto lines = store.log(job_id, 0, 1000); lines.has_value()) {
      for (const auto& l : *lines) {
        if (l.line == want) return true;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return false;
}

}  // namespace

LB_TEST(supervisor_knows_where_its_own_binary_is) {
  auto path = self_executable_path();
  LB_REQUIRE(path.has_value());
  LB_CHECK(!path->empty());
  LB_CHECK(path->front() == '/');  // absolute, so it does not depend on cwd
  LB_CHECK(std::filesystem::exists(*path));
}

LB_TEST(supervisor_start_tick_identifies_a_live_process_and_not_a_dead_one) {
  const auto mine = process_start_tick(static_cast<int>(::getpid()));
  LB_REQUIRE(mine.has_value());
  LB_CHECK(*mine > 0);
  // Stable across calls: it is a property of the process, not of the moment.
  LB_CHECK(process_start_tick(static_cast<int>(::getpid())) == mine);
  // Pid 0 is not a process anyone can ask about, and a very high pid is almost
  // certainly free. Neither may report a start time.
  LB_CHECK(!process_start_tick(0).has_value());
  LB_CHECK(!process_start_tick(-1).has_value());
}

LB_TEST(supervisor_records_a_clean_exit) {
  auto store = Store::open(fresh_db("lb_sup_exit0.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  const auto job = sup.start(sh(a_pipeline(*store), "exit 0"));
  LB_REQUIRE(job.has_value());

  const auto row = await_job(sup, *store, *job);
  LB_REQUIRE(row.has_value());
  LB_CHECK(row->state == JobState::exited);
  LB_CHECK(row->exit_code.value_or(-1) == 0);
  LB_CHECK(!row->term_signal.has_value());
  LB_CHECK(row->pid > 0);
  LB_CHECK(row->ended_at.has_value());
}

// The exit code has to survive intact: the taxonomy in error.hpp is an
// operational contract, so a job that exited 17 (sink_apply) must not be
// flattened into "failed".
LB_TEST(supervisor_preserves_a_nonzero_exit_code) {
  auto store = Store::open(fresh_db("lb_sup_exit17.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  const auto job = sup.start(sh(a_pipeline(*store), "exit 17"));
  LB_REQUIRE(job.has_value());

  const auto row = await_job(sup, *store, *job);
  LB_REQUIRE(row.has_value());
  LB_CHECK(row->state == JobState::exited);
  LB_CHECK(row->exit_code.value_or(-1) == 17);
}

LB_TEST(supervisor_reports_a_killed_job_as_signalled_not_as_an_exit_code) {
  auto store = Store::open(fresh_db("lb_sup_kill.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  const auto job = sup.start(sh(a_pipeline(*store), "sleep 30"));
  LB_REQUIRE(job.has_value());

  // Wait for the pid to be recorded before killing it, so the test cannot pass
  // by killing nothing.
  pid_t pid = 0;
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  while (std::chrono::steady_clock::now() < deadline) {
    auto row = store->job(*job);
    if (row && row->has_value() && (*row)->pid > 0) {
      pid = (*row)->pid;
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  LB_REQUIRE(pid > 0);
  LB_REQUIRE(::kill(pid, SIGKILL) == 0);

  const auto row = await_job(sup, *store, *job);
  LB_REQUIRE(row.has_value());
  LB_CHECK(row->state == JobState::signalled);
  LB_CHECK(row->term_signal.value_or(-1) == SIGKILL);
  // 128+9 is a shell convention, not something waitpid reported. Inventing it
  // here would make a killed job indistinguishable from one that exited 137.
  LB_CHECK(!row->exit_code.has_value());
}

LB_TEST(supervisor_captures_both_streams_in_order_and_labels_them) {
  auto store = Store::open(fresh_db("lb_sup_output.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  const auto job =
      sup.start(sh(a_pipeline(*store), "echo one; echo two; echo problem 1>&2; echo three"));
  LB_REQUIRE(job.has_value());
  LB_REQUIRE(await_job(sup, *store, *job).has_value());

  auto lines = store->log(*job, 0, 100);
  LB_REQUIRE(lines.has_value());

  std::string stdout_text;
  std::string stderr_text;
  for (const auto& l : *lines) {
    (l.stream == LogStream::out ? stdout_text : stderr_text) += l.line + "|";
  }
  // Order within a stream is guaranteed; order *between* two pipes is not, so
  // nothing here asserts one.
  LB_CHECK(stdout_text == "one|two|three|");
  LB_CHECK(stderr_text == "problem|");
}

// The last thing a failing job prints is usually the reason it failed. If the
// job were marked finished before its pipes drained, that line would be
// racing the dashboard's final poll.
LB_TEST(supervisor_has_the_final_line_stored_before_the_job_is_marked_finished) {
  auto store = Store::open(fresh_db("lb_sup_lastline.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  const auto job = sup.start(sh(a_pipeline(*store), "echo 'dying now' 1>&2; exit 13"));
  LB_REQUIRE(job.has_value());

  const auto row = await_job(sup, *store, *job);
  LB_REQUIRE(row.has_value());
  LB_CHECK(row->exit_code.value_or(-1) == 13);

  auto lines = store->log(*job, 0, 100);
  LB_REQUIRE(lines.has_value() && !lines->empty());
  LB_CHECK(lines->back().line == "dying now");
  LB_CHECK(lines->back().stream == LogStream::err);
}

// Output with no trailing newline is still output — losing it would most often
// lose a prompt or a final error.
LB_TEST(supervisor_keeps_a_final_line_that_has_no_newline) {
  auto store = Store::open(fresh_db("lb_sup_nonewline.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  const auto job = sup.start(sh(a_pipeline(*store), "printf 'no newline here'"));
  LB_REQUIRE(job.has_value());
  LB_REQUIRE(await_job(sup, *store, *job).has_value());

  auto lines = store->log(*job, 0, 10);
  LB_REQUIRE(lines.has_value() && lines->size() == 1);
  LB_CHECK((*lines)[0].line == "no newline here");
}

LB_TEST(supervisor_stop_terminates_a_running_job) {
  auto store = Store::open(fresh_db("lb_sup_stop.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  // Default SIGTERM disposition: the shell dies on it, which is what `run` does
  // deliberately through its own handler.
  const auto job = sup.start(sh(a_pipeline(*store), "echo ready; sleep 30"));
  LB_REQUIRE(job.has_value());

  LB_REQUIRE(await_line(sup, *store, *job, "ready"));
  LB_REQUIRE(sup.is_running(*job));
  LB_REQUIRE(sup.stop(*job).has_value());

  const auto row = await_job(sup, *store, *job);
  LB_REQUIRE(row.has_value());
  LB_CHECK(row->stop_requested);
  LB_CHECK(row->state == JobState::signalled);
  LB_CHECK(row->term_signal.value_or(-1) == SIGTERM);
  // It complied, so the escalation never fired.
  LB_CHECK(row->term_signal.value_or(-1) != SIGKILL);
}

// A job that ignores SIGTERM must not be able to sit in the list forever.
LB_TEST(supervisor_escalates_to_sigkill_when_the_grace_period_passes) {
  auto store = Store::open(fresh_db("lb_sup_escalate.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  sup.set_stop_grace(std::chrono::seconds(1));

  // "trapped" is printed *after* the trap is installed, so waiting for it is
  // what makes the SIGTERM below land on a process that really does ignore it.
  // Without the wait this case passes or fails on scheduling: the shell dies of
  // the default SIGTERM disposition and reports signal 15, and the test then
  // "proves" an escalation that never happened.
  const auto job = sup.start(
      sh(a_pipeline(*store), "trap '' TERM; echo trapped; while :; do sleep 0.2; done"));
  LB_REQUIRE(job.has_value());

  LB_REQUIRE(await_line(sup, *store, *job, "trapped"));
  LB_REQUIRE(sup.is_running(*job));
  LB_REQUIRE(sup.stop(*job).has_value());

  const auto row = await_job(sup, *store, *job, std::chrono::seconds(15));
  LB_REQUIRE(row.has_value());
  LB_CHECK(row->state == JobState::signalled);
  // SIGTERM was ignored, so only SIGKILL can have ended it — which is also the
  // record an operator needs to see that the job did not shut down cleanly.
  LB_CHECK(row->term_signal.value_or(-1) == SIGKILL);
}

// A pipe reaches EOF when the *last* writer closes it, and a job's children
// inherit its stdout. So a grandchild outliving the job holds the pipe open,
// and a supervisor that finalises only on EOF shows a dead job as running for
// as long as the grandchild feels like living.
//
// This is not hypothetical: it is what `stop` produces. SIGTERM kills the
// shell, and the `sleep` it had already started carries on holding the pipe.
// Found by that exact case timing out.
LB_TEST(supervisor_finalises_a_dead_job_whose_grandchild_still_holds_the_pipe) {
  auto store = Store::open(fresh_db("lb_sup_orphan_pipe.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");

  // The shell starts a long-lived child, then exits immediately itself. The
  // grandchild inherits the pipe and keeps it open well past the drain grace.
  const auto job = sup.start(sh(a_pipeline(*store), "sleep 30 & echo started; exit 3"));
  LB_REQUIRE(job.has_value());

  const auto started = std::chrono::steady_clock::now();
  const auto row = await_job(sup, *store, *job, std::chrono::seconds(20));
  const auto took = std::chrono::steady_clock::now() - started;

  LB_REQUIRE(row.has_value());
  LB_CHECK(row->state == JobState::exited);
  LB_CHECK(row->exit_code.value_or(-1) == 3);
  // Bounded by the drain grace, not by the grandchild's 30 seconds.
  LB_CHECK(took < std::chrono::seconds(15));
  // And the output written before it exited is still there — the grace drains,
  // it does not discard.
  auto lines = store->log(*job, 0, 100);
  LB_REQUIRE(lines.has_value() && !lines->empty());
  LB_CHECK(lines->front().line == "started");
}

// `serve` deliberately does not kill its jobs on shutdown — the adoption path
// exists so a restart can pick them back up. That means the supervisor is
// routinely destroyed with a live child, and each child's reader thread is
// blocked waiting for a pipe EOF that a long-running pipeline will not produce
// for days. Without the destructor releasing those readers first, `serve` hangs
// on Ctrl-C instead of exiting.
//
// This case is bounded on purpose: it measures how long destruction takes, so a
// regression shows up as a failed assertion rather than as a suite that never
// finishes.
LB_TEST(supervisor_destruction_does_not_wait_for_a_job_that_is_still_running) {
  auto store = Store::open(fresh_db("lb_sup_dtor.db"));
  LB_REQUIRE(store.has_value());

  std::int64_t job = 0;
  const auto started = std::chrono::steady_clock::now();
  {
    Supervisor sup(*store, "/bin/sh");
    auto id = sup.start(sh(a_pipeline(*store), "echo alive; sleep 60"));
    LB_REQUIRE(id.has_value());
    job = *id;
    LB_REQUIRE(await_line(sup, *store, job, "alive"));
    LB_REQUIRE(sup.is_running(job));
  }  // ~Supervisor here, with the job still running
  const auto took = std::chrono::steady_clock::now() - started;
  LB_CHECK(took < std::chrono::seconds(15));

  // And the job really was still alive, so this is not passing because the
  // child had already exited.
  auto row = store->job(job);
  LB_REQUIRE(row.has_value() && row->has_value());
  LB_CHECK((*row)->state == JobState::running);
  if ((*row)->pid > 0) ::kill((*row)->pid, SIGKILL);
}

LB_TEST(supervisor_refuses_to_stop_a_job_it_is_not_running) {
  auto store = Store::open(fresh_db("lb_sup_stop_unknown.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  auto err = sup.stop(9999);
  LB_REQUIRE(!err.has_value());
  LB_CHECK(err.error().message.find("not running here") != std::string::npos);
}

LB_TEST(supervisor_reports_a_failed_spawn_rather_than_leaving_the_job_running) {
  auto store = Store::open(fresh_db("lb_sup_badexe.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/nonexistent/lightbytes");
  auto job = sup.start(sh(a_pipeline(*store), "exit 0"));
  LB_REQUIRE(!job.has_value());

  // And the row it had already written is closed out, not left running for
  // reconcile() to call orphaned later.
  JobQuery q;
  auto rows = store->jobs(q);
  LB_REQUIRE(rows.has_value() && rows->size() == 1);
  LB_CHECK((*rows)[0].state != JobState::running);
}

// Reconciliation, the state after `serve` is killed and restarted.
LB_TEST(supervisor_reconcile_orphans_a_job_whose_process_is_gone) {
  auto store = Store::open(fresh_db("lb_sup_reconcile_gone.db"));
  LB_REQUIRE(store.has_value());
  const auto pipeline = a_pipeline(*store);

  JobRow row;
  row.pipeline_id = pipeline;
  row.verb = "run";
  auto job = store->begin_job(row);
  LB_REQUIRE(job.has_value());
  // A pid that is almost certainly free, with a start tick that cannot match
  // anything if it is not.
  LB_CHECK(store->record_pid(*job, 999999, 123456789).has_value());

  Supervisor sup(*store, "/bin/sh");
  auto orphaned = sup.reconcile();
  LB_REQUIRE(orphaned.has_value());
  LB_CHECK(*orphaned == 1);

  auto after = store->job(*job);
  LB_REQUIRE(after.has_value() && after->has_value());
  LB_CHECK((*after)->state == JobState::orphaned);
  LB_CHECK(!(*after)->exit_code.has_value());
}

// A job recorded before its fork, with `serve` dying in the window between.
LB_TEST(supervisor_reconcile_orphans_a_job_that_never_got_a_pid) {
  auto store = Store::open(fresh_db("lb_sup_reconcile_nopid.db"));
  LB_REQUIRE(store.has_value());

  JobRow row;
  row.pipeline_id = a_pipeline(*store);
  row.verb = "snapshot";
  auto job = store->begin_job(row);
  LB_REQUIRE(job.has_value());

  Supervisor sup(*store, "/bin/sh");
  auto orphaned = sup.reconcile();
  LB_REQUIRE(orphaned.has_value());
  LB_CHECK(*orphaned == 1);

  auto after = store->job(*job);
  LB_REQUIRE(after.has_value() && after->has_value());
  LB_CHECK((*after)->state == JobState::orphaned);
}

// The bug the start tick exists to prevent: a stored pid that is live again
// because the number was reused. Simulated with this very process — certainly
// alive, certainly not the job — and a start tick that does not match.
LB_TEST(supervisor_reconcile_does_not_adopt_a_reused_pid) {
  auto store = Store::open(fresh_db("lb_sup_reconcile_reuse.db"));
  LB_REQUIRE(store.has_value());

  JobRow row;
  row.pipeline_id = a_pipeline(*store);
  row.verb = "run";
  auto job = store->begin_job(row);
  LB_REQUIRE(job.has_value());

  const int live_pid = static_cast<int>(::getpid());
  const auto real_tick = process_start_tick(live_pid);
  LB_REQUIRE(real_tick.has_value());
  LB_CHECK(store->record_pid(*job, live_pid, *real_tick + 1).has_value());

  Supervisor sup(*store, "/bin/sh");
  std::int64_t adopted = 0;
  auto orphaned = sup.reconcile(&adopted);
  LB_REQUIRE(orphaned.has_value());
  // The pid is alive. Adopting on the pid alone would put this test process
  // into the job list with a kill button beside it.
  LB_CHECK(*orphaned == 1);
  LB_CHECK(adopted == 0);
  LB_CHECK(!sup.is_running(*job));
}

// The other half of the same rule: a pid that is alive *and* whose start tick
// matches really is the job, and must survive the restart in the list.
LB_TEST(supervisor_reconcile_adopts_a_process_that_is_genuinely_still_alive) {
  auto store = Store::open(fresh_db("lb_sup_reconcile_adopt.db"));
  LB_REQUIRE(store.has_value());

  JobRow row;
  row.pipeline_id = a_pipeline(*store);
  row.verb = "run";
  auto job = store->begin_job(row);
  LB_REQUIRE(job.has_value());

  const int live_pid = static_cast<int>(::getpid());
  const auto real_tick = process_start_tick(live_pid);
  LB_REQUIRE(real_tick.has_value());
  LB_CHECK(store->record_pid(*job, live_pid, *real_tick).has_value());

  Supervisor sup(*store, "/bin/sh");
  std::int64_t adopted = 0;
  auto orphaned = sup.reconcile(&adopted);
  LB_REQUIRE(orphaned.has_value());
  LB_CHECK(*orphaned == 0);
  LB_CHECK(adopted == 1);
  LB_CHECK(sup.is_running(*job));

  auto after = store->job(*job);
  LB_REQUIRE(after.has_value() && after->has_value());
  LB_CHECK((*after)->state == JobState::running);

  const auto live = sup.running();
  LB_REQUIRE(live.size() == 1);
  // Adopted, so observable and signallable — but never reapable, because it was
  // reparented to init when the previous supervisor died.
  LB_CHECK(!live[0].ours);
}

LB_TEST(supervisor_runs_several_jobs_at_once_and_keeps_their_output_apart) {
  auto store = Store::open(fresh_db("lb_sup_concurrent.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  const auto pipeline = a_pipeline(*store);

  const auto a = sup.start(sh(pipeline, "for i in 1 2 3; do echo a$i; done"));
  const auto b = sup.start(sh(pipeline, "for i in 1 2 3; do echo b$i; done"));
  LB_REQUIRE(a.has_value() && b.has_value());
  LB_REQUIRE(await_job(sup, *store, *a).has_value());
  LB_REQUIRE(await_job(sup, *store, *b).has_value());

  auto a_lines = store->log(*a, 0, 100);
  auto b_lines = store->log(*b, 0, 100);
  LB_REQUIRE(a_lines.has_value() && b_lines.has_value());
  LB_REQUIRE(a_lines->size() == 3 && b_lines->size() == 3);
  LB_CHECK((*a_lines)[0].line == "a1" && (*a_lines)[2].line == "a3");
  LB_CHECK((*b_lines)[0].line == "b1" && (*b_lines)[2].line == "b3");
}

// A chatty job must not be able to grow the store without bound.
LB_TEST(supervisor_caps_the_stored_output_of_a_very_chatty_job) {
  auto store = Store::open(fresh_db("lb_sup_chatty.db"));
  LB_REQUIRE(store.has_value());
  Supervisor sup(*store, "/bin/sh");
  const auto job = sup.start(sh(a_pipeline(*store),
                                "i=0; while [ $i -lt 6000 ]; do echo line$i; i=$((i+1)); done"));
  LB_REQUIRE(job.has_value());
  LB_REQUIRE(await_job(sup, *store, *job, std::chrono::seconds(30)).has_value());

  auto lines = store->log(*job, 0, 100000);
  LB_REQUIRE(lines.has_value());
  LB_CHECK(lines->size() <= Store::kDefaultLogCap);
  LB_REQUIRE(!lines->empty());
  // The tail is what survives: the end of a job's output is what explains it.
  LB_CHECK(lines->back().line == "line5999");
}
