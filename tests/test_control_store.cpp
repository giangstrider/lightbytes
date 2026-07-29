#include "lb/control/store.hpp"

#include <sqlite3.h>

#include <filesystem>
#include <string>

#include "lb_test.hpp"

namespace {

using namespace lb;
using namespace lb::control;

// A fresh file per test. Removed before rather than after, so a failing test
// leaves its database behind to be inspected.
std::string fresh_db(const char* name) {
  const auto path = std::filesystem::temp_directory_path() / name;
  std::error_code ec;
  std::filesystem::remove(path, ec);
  std::filesystem::remove(path.string() + "-wal", ec);
  std::filesystem::remove(path.string() + "-shm", ec);
  return path.string();
}

std::int64_t a_pipeline(Store& s, const char* name = "main") {
  PipelineRow p;
  p.name = name;
  p.config_path = "/etc/lightbytes/main.toml";
  auto id = s.put_pipeline(p);
  LB_CHECK(id.has_value());
  return id.value_or(0);
}

std::int64_t a_job(Store& s, std::int64_t pipeline_id, const char* verb = "run") {
  JobRow j;
  j.pipeline_id = pipeline_id;
  j.verb = verb;
  j.argv_json = R"(["run","--config","/etc/lightbytes/main.toml"])";
  auto id = s.begin_job(j);
  LB_CHECK(id.has_value());
  return id.value_or(0);
}

}  // namespace

LB_TEST(store_creates_its_schema_and_stamps_the_version) {
  auto s = Store::open(fresh_db("lb_ctl_create.db"));
  LB_REQUIRE(s.has_value());
  LB_CHECK(s->schema_version() == 1);
}

LB_TEST(store_reopens_an_existing_file_without_remigrating) {
  const std::string path = fresh_db("lb_ctl_reopen.db");
  std::int64_t id = 0;
  {
    auto s = Store::open(path);
    LB_REQUIRE(s.has_value());
    id = a_pipeline(*s, "reopened");
  }
  auto again = Store::open(path);
  LB_REQUIRE(again.has_value());
  LB_CHECK(again->schema_version() == 1);
  auto p = again->pipeline(id);
  LB_REQUIRE(p.has_value() && p->has_value());
  LB_CHECK((*p)->name == "reopened");
}

// The migration has to run against a database that already exists but predates
// the schema — the shape an upgrade actually meets. An existing file whose
// user_version is still 0 is exactly that state.
LB_TEST(store_migrates_a_preexisting_empty_database) {
  const std::string path = fresh_db("lb_ctl_migrate.db");
  {
    sqlite3* raw = nullptr;
    LB_REQUIRE(sqlite3_open(path.c_str(), &raw) == SQLITE_OK);
    LB_CHECK(sqlite3_exec(raw, "CREATE TABLE unrelated(x)", nullptr, nullptr, nullptr) ==
             SQLITE_OK);
    sqlite3_close(raw);
  }
  auto s = Store::open(path);
  LB_REQUIRE(s.has_value());
  LB_CHECK(s->schema_version() == 1);
  // And the schema is really usable, not merely stamped.
  LB_CHECK(a_pipeline(*s, "after-migration") > 0);
}

// Opening a store from the future must refuse rather than run an old reader over
// a new file. Simulated by stamping a version this binary does not know.
LB_TEST(store_refuses_a_newer_schema_rather_than_downgrading) {
  const std::string path = fresh_db("lb_ctl_future.db");
  {
    auto s = Store::open(path);
    LB_REQUIRE(s.has_value());
  }
  {
    sqlite3* raw = nullptr;
    LB_REQUIRE(sqlite3_open(path.c_str(), &raw) == SQLITE_OK);
    LB_CHECK(sqlite3_exec(raw, "PRAGMA user_version = 999", nullptr, nullptr, nullptr) ==
             SQLITE_OK);
    sqlite3_close(raw);
  }
  auto s = Store::open(path);
  LB_REQUIRE(!s.has_value());
  LB_CHECK(s.error().cls == ErrorClass::config);
  LB_CHECK(s.error().message.find("newer lightbytes") != std::string::npos);
}

LB_TEST(store_settings_round_trip_and_overwrite) {
  auto s = Store::open(fresh_db("lb_ctl_settings.db"));
  LB_REQUIRE(s.has_value());

  auto missing = s->setting("poll_interval");
  LB_REQUIRE(missing.has_value());
  LB_CHECK(!missing->has_value());

  LB_CHECK(s->put_setting("poll_interval", "1s").has_value());
  LB_CHECK(s->put_setting("theme", "dark").has_value());
  LB_CHECK(s->put_setting("poll_interval", "5s").has_value());

  auto got = s->setting("poll_interval");
  LB_REQUIRE(got.has_value() && got->has_value());
  LB_CHECK(**got == "5s");

  auto all = s->settings();
  LB_REQUIRE(all.has_value() && all->size() == 2);
  LB_CHECK((*all)[0].first == "poll_interval");  // ordered by key
  LB_CHECK((*all)[1].first == "theme");
}

// Registering an existing name updates it: "create" and "save" are one gesture
// in the dashboard, and a duplicate-name error there would be nothing but noise.
LB_TEST(store_registering_a_known_pipeline_name_updates_it) {
  auto s = Store::open(fresh_db("lb_ctl_pipeline_upsert.db"));
  LB_REQUIRE(s.has_value());

  PipelineRow p;
  p.name = "prod";
  p.config_path = "/etc/a.toml";
  auto first = s->put_pipeline(p);
  LB_REQUIRE(first.has_value());

  p.config_path = "/etc/b.toml";
  auto second = s->put_pipeline(p);
  LB_REQUIRE(second.has_value());
  // The same row, not a second one — and the id is the real one, which
  // last_insert_rowid() would not have given on the update branch of the upsert.
  LB_CHECK(*first == *second);

  auto rows = s->pipelines();
  LB_REQUIRE(rows.has_value() && rows->size() == 1);
  LB_CHECK((*rows)[0].config_path == "/etc/b.toml");
}

LB_TEST(store_records_a_job_from_intent_through_to_its_exit) {
  auto s = Store::open(fresh_db("lb_ctl_job.db"));
  LB_REQUIRE(s.has_value());
  const auto pipeline = a_pipeline(*s);
  const auto job = a_job(*s, pipeline);

  // Before the fork: visible, running, no pid. A crash here must leave a job
  // that can be seen, not a process that cannot.
  auto pending = s->job(job);
  LB_REQUIRE(pending.has_value() && pending->has_value());
  LB_CHECK((*pending)->state == JobState::running);
  LB_CHECK((*pending)->pid == 0);
  LB_CHECK((*pending)->started_at > 0);
  LB_CHECK(!(*pending)->ended_at.has_value());

  LB_CHECK(s->record_pid(job, 4242, 987654).has_value());
  LB_CHECK(s->finish_job(job, JobOutcome{JobState::exited, 17, std::nullopt}).has_value());

  auto done = s->job(job);
  LB_REQUIRE(done.has_value() && done->has_value());
  LB_CHECK((*done)->state == JobState::exited);
  LB_CHECK((*done)->pid == 4242);
  LB_CHECK((*done)->pid_start_tick == 987654);
  LB_CHECK((*done)->exit_code.value_or(-1) == 17);
  LB_CHECK(!(*done)->term_signal.has_value());
  LB_CHECK((*done)->ended_at.has_value());
}

// A signalled job is a distinct state from an exited one, and its exit code
// stays absent rather than being invented — 128+signal is a shell convention,
// not something waitpid reported.
LB_TEST(store_keeps_a_signalled_job_distinct_from_an_exited_one) {
  auto s = Store::open(fresh_db("lb_ctl_signal.db"));
  LB_REQUIRE(s.has_value());
  const auto job = a_job(*s, a_pipeline(*s));

  LB_CHECK(s->finish_job(job, JobOutcome{JobState::signalled, std::nullopt, 9}).has_value());
  auto row = s->job(job);
  LB_REQUIRE(row.has_value() && row->has_value());
  LB_CHECK((*row)->state == JobState::signalled);
  LB_CHECK((*row)->term_signal.value_or(-1) == 9);
  LB_CHECK(!(*row)->exit_code.has_value());
}

LB_TEST(store_lists_running_jobs_and_filters_by_pipeline_and_state) {
  auto s = Store::open(fresh_db("lb_ctl_job_query.db"));
  LB_REQUIRE(s.has_value());
  const auto a = a_pipeline(*s, "a");
  const auto b = a_pipeline(*s, "b");

  const auto a_run = a_job(*s, a, "run");
  a_job(*s, a, "snapshot");
  const auto b_run = a_job(*s, b, "run");

  LB_CHECK(s->finish_job(a_run, JobOutcome{JobState::exited, 0, std::nullopt}).has_value());

  auto running = s->running_jobs();
  LB_REQUIRE(running.has_value());
  LB_CHECK(running->size() == 2);

  JobQuery q;
  q.pipeline_id = b;
  auto only_b = s->jobs(q);
  LB_REQUIRE(only_b.has_value() && only_b->size() == 1);
  LB_CHECK((*only_b)[0].id == b_run);

  JobQuery exited;
  exited.state = JobState::exited;
  auto done = s->jobs(exited);
  LB_REQUIRE(done.has_value() && done->size() == 1);
  LB_CHECK((*done)[0].id == a_run);

  // Newest first: the dashboard's list is a history, read from the top.
  JobQuery all;
  auto every = s->jobs(all);
  LB_REQUIRE(every.has_value() && every->size() == 3);
  LB_CHECK((*every)[0].id > (*every)[2].id);
}

LB_TEST(store_deleting_a_pipeline_takes_its_jobs_and_logs_with_it) {
  auto s = Store::open(fresh_db("lb_ctl_cascade.db"));
  LB_REQUIRE(s.has_value());
  const auto pipeline = a_pipeline(*s);
  const auto job = a_job(*s, pipeline);
  LB_CHECK(s->append_log(job, LogStream::out, "hello").has_value());

  LB_CHECK(s->delete_pipeline(pipeline).has_value());

  auto gone = s->job(job);
  LB_REQUIRE(gone.has_value());
  LB_CHECK(!gone->has_value());
  // The cascade only fires with foreign_keys ON, which SQLite leaves off by
  // default on both platforms this builds for. Verified non-vacuous: dropping
  // that pragma from Store::open fails these two checks.
  auto lines = s->log(job, 0, 100);
  LB_REQUIRE(lines.has_value());
  LB_CHECK(lines->empty());
}

LB_TEST(store_log_appends_in_order_and_paginates_from_a_sequence) {
  auto s = Store::open(fresh_db("lb_ctl_log.db"));
  LB_REQUIRE(s.has_value());
  const auto job = a_job(*s, a_pipeline(*s));

  LB_CHECK(s->append_log(job, LogStream::out, "first").has_value());
  LB_CHECK(s->append_log(job, LogStream::err, "second").has_value());
  LB_CHECK(s->append_log(job, LogStream::out, "third").has_value());

  auto all = s->log(job, 0, 100);
  LB_REQUIRE(all.has_value() && all->size() == 3);
  LB_CHECK((*all)[0].seq == 1 && (*all)[0].line == "first");
  LB_CHECK((*all)[1].stream == LogStream::err);
  LB_CHECK((*all)[2].line == "third");

  auto tail = s->log(job, 2, 100);
  LB_REQUIRE(tail.has_value() && tail->size() == 1);
  LB_CHECK((*tail)[0].seq == 3);
}

// A `run` job is unbounded in time, so its log is unbounded in size. The cap is
// what stops the control plane from being the thing that fills the disk — and
// the sequence must keep climbing across a trim, or a client polling
// `?from=<seq>` would be handed lines it has already seen.
//
// Verified non-vacuous: deriving seq from COUNT(*) instead of MAX(seq) makes the
// numbers collide with surviving rows the moment the first trim happens, and
// this case fails.
LB_TEST(store_log_cap_drops_the_oldest_lines_without_rewinding_the_sequence) {
  auto s = Store::open(fresh_db("lb_ctl_log_cap.db"));
  LB_REQUIRE(s.has_value());
  const auto job = a_job(*s, a_pipeline(*s));

  for (int i = 1; i <= 20; ++i) {
    LB_CHECK(s->append_log(job, LogStream::out, "line " + std::to_string(i), 5).has_value());
  }

  auto kept = s->log(job, 0, 100);
  LB_REQUIRE(kept.has_value() && kept->size() == 5);
  LB_CHECK(kept->front().seq == 16);
  LB_CHECK(kept->front().line == "line 16");
  LB_CHECK(kept->back().seq == 20);
  LB_CHECK(kept->back().line == "line 20");

  // A client that had read up to seq 18 gets only what came after it.
  auto since = s->log(job, 18, 100);
  LB_REQUIRE(since.has_value() && since->size() == 2);
  LB_CHECK((*since)[0].seq == 19);
}

LB_TEST(store_recon_results_keep_mismatch_and_incomparable_apart) {
  auto s = Store::open(fresh_db("lb_ctl_recon.db"));
  LB_REQUIRE(s.has_value());
  const auto pipeline = a_pipeline(*s);
  const auto mismatched = a_job(*s, pipeline, "recon");
  const auto blocked = a_job(*s, pipeline, "recon");

  ReconRow a;
  a.job_id = mismatched;
  a.mode = "schema";
  a.table_name = "public.orders";
  a.verdict = "mismatch";
  a.findings_json = R"({"findings":[{"severity":"warning"}]})";
  LB_CHECK(s->put_recon(a).has_value());

  ReconRow b;
  b.job_id = blocked;
  b.mode = "schema";
  b.table_name = "public.orders";
  b.verdict = "incomparable";
  LB_CHECK(s->put_recon(b).has_value());

  auto got_a = s->recon(mismatched);
  auto got_b = s->recon(blocked);
  LB_REQUIRE(got_a.has_value() && got_a->has_value());
  LB_REQUIRE(got_b.has_value() && got_b->has_value());
  // Exit 21 and exit 22 are different alerts (DESIGN §17.9); a store that
  // rendered both as "failed" would erase the distinction at the first hop.
  LB_CHECK((*got_a)->verdict == "mismatch");
  LB_CHECK((*got_b)->verdict == "incomparable");
  LB_CHECK((*got_a)->findings_json.find("warning") != std::string::npos);
}

LB_TEST(store_recon_result_is_replaceable_for_one_job) {
  auto s = Store::open(fresh_db("lb_ctl_recon_upsert.db"));
  LB_REQUIRE(s.has_value());
  const auto job = a_job(*s, a_pipeline(*s), "recon");

  ReconRow r;
  r.job_id = job;
  r.mode = "schema";
  r.verdict = "clean";
  LB_CHECK(s->put_recon(r).has_value());
  r.verdict = "mismatch";
  r.findings_json = R"({"n":1})";
  LB_CHECK(s->put_recon(r).has_value());

  auto got = s->recon(job);
  LB_REQUIRE(got.has_value() && got->has_value());
  LB_CHECK((*got)->verdict == "mismatch");
}

LB_TEST(store_marks_a_stop_request_without_ending_the_job) {
  auto s = Store::open(fresh_db("lb_ctl_stop.db"));
  LB_REQUIRE(s.has_value());
  const auto job = a_job(*s, a_pipeline(*s));

  LB_CHECK(s->mark_stop_requested(job).has_value());
  auto row = s->job(job);
  LB_REQUIRE(row.has_value() && row->has_value());
  // Still running: asking is not the same as having stopped, and the difference
  // is what tells an operator whether SIGTERM was honoured.
  LB_CHECK((*row)->stop_requested);
  LB_CHECK((*row)->state == JobState::running);
}

LB_TEST(store_job_states_round_trip_through_their_names) {
  for (const auto st : {JobState::running, JobState::exited, JobState::signalled,
                        JobState::orphaned}) {
    LB_CHECK(job_state_from(to_string(st)).value_or(JobState::running) == st);
  }
  LB_CHECK(!job_state_from("nonsense").has_value());
}
