#include "lb/control/store.hpp"

#include <sqlite3.h>

#include <chrono>
#include <utility>

namespace lb::control {

namespace {

// Bumped only alongside a migration step in `migrate()`. A store written by a
// newer binary is refused rather than opened: silently running an old schema
// reader over a new file is how a "harmless" downgrade loses a column.
constexpr int kSchemaVersion = 1;

constexpr const char* kSchemaV1 = R"SQL(
CREATE TABLE setting (
  key   TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE pipeline (
  id          INTEGER PRIMARY KEY,
  name        TEXT NOT NULL UNIQUE,
  config_path TEXT NOT NULL DEFAULT '',
  config_toml TEXT NOT NULL DEFAULT '',
  created_at  INTEGER NOT NULL
);

CREATE TABLE job (
  id             INTEGER PRIMARY KEY,
  pipeline_id    INTEGER NOT NULL REFERENCES pipeline(id) ON DELETE CASCADE,
  verb           TEXT    NOT NULL,
  argv_json      TEXT    NOT NULL DEFAULT '[]',
  state          TEXT    NOT NULL,
  pid            INTEGER NOT NULL DEFAULT 0,
  started_at     INTEGER NOT NULL,
  pid_start_tick INTEGER NOT NULL DEFAULT 0,
  ended_at       INTEGER,
  exit_code      INTEGER,
  term_signal    INTEGER,
  stop_requested INTEGER NOT NULL DEFAULT 0
);

CREATE INDEX job_by_pipeline ON job(pipeline_id, id DESC);
CREATE INDEX job_by_state    ON job(state, id DESC);

CREATE TABLE job_log (
  job_id INTEGER NOT NULL REFERENCES job(id) ON DELETE CASCADE,
  seq    INTEGER NOT NULL,
  stream TEXT    NOT NULL,
  line   TEXT    NOT NULL,
  PRIMARY KEY (job_id, seq)
);

CREATE TABLE recon_run (
  job_id        INTEGER PRIMARY KEY REFERENCES job(id) ON DELETE CASCADE,
  mode          TEXT NOT NULL,
  left_uri      TEXT NOT NULL DEFAULT '',
  right_uri     TEXT NOT NULL DEFAULT '',
  table_name    TEXT NOT NULL DEFAULT '',
  verdict       TEXT NOT NULL DEFAULT '',
  findings_json TEXT NOT NULL DEFAULT ''
);
)SQL";

std::int64_t now_epoch() {
  return std::chrono::duration_cast<std::chrono::seconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

Error sql_error(sqlite3* db, std::string_view what) {
  const char* msg = db ? sqlite3_errmsg(db) : nullptr;
  const int primary = db ? (sqlite3_extended_errcode(db) & 0xFF) : SQLITE_ERROR;
  // A full disk or a locked file is an operational condition, not a bug in this
  // code, and the exit codes are what a script reacts to — so the two must not
  // both come out as `internal`.
  ErrorClass cls = ErrorClass::internal;
  switch (primary) {
    case SQLITE_FULL:
    case SQLITE_IOERR:
    case SQLITE_NOMEM:
    case SQLITE_BUSY:
    case SQLITE_LOCKED:
      cls = ErrorClass::resource;
      break;
    case SQLITE_CANTOPEN:
    case SQLITE_READONLY:
    case SQLITE_PERM:
    case SQLITE_NOTADB:
      cls = ErrorClass::config;
      break;
    default:
      break;
  }
  return Error{cls, std::string(what) + ": " + (msg ? msg : "unknown sqlite error")};
}

// Prepared statement with a destructor. Every query in this file goes through
// one, so no path can leak a statement onto a connection that is later closed —
// sqlite3_close() fails outright while one is outstanding.
class Stmt {
 public:
  Stmt(sqlite3* db, std::string_view sql) : db_(db) {
    rc_ = sqlite3_prepare_v2(db, sql.data(), static_cast<int>(sql.size()), &s_, nullptr);
  }
  ~Stmt() {
    if (s_) sqlite3_finalize(s_);
  }
  Stmt(const Stmt&) = delete;
  Stmt& operator=(const Stmt&) = delete;

  bool prepared() const { return rc_ == SQLITE_OK && s_ != nullptr; }

  Stmt& text(int i, std::string_view v) {
    if (s_) sqlite3_bind_text(s_, i, v.data(), static_cast<int>(v.size()), SQLITE_TRANSIENT);
    return *this;
  }
  Stmt& i64(int i, std::int64_t v) {
    if (s_) sqlite3_bind_int64(s_, i, v);
    return *this;
  }
  Stmt& opt_i64(int i, std::optional<std::int64_t> v) {
    if (!s_) return *this;
    if (v) sqlite3_bind_int64(s_, i, *v);
    else sqlite3_bind_null(s_, i);
    return *this;
  }

  int step() { return s_ ? sqlite3_step(s_) : SQLITE_ERROR; }

  std::int64_t col_i64(int i) const { return sqlite3_column_int64(s_, i); }
  bool col_null(int i) const { return sqlite3_column_type(s_, i) == SQLITE_NULL; }
  std::optional<int> col_opt_int(int i) const {
    if (col_null(i)) return std::nullopt;
    return sqlite3_column_int(s_, i);
  }
  std::optional<std::int64_t> col_opt_i64(int i) const {
    if (col_null(i)) return std::nullopt;
    return sqlite3_column_int64(s_, i);
  }
  std::string col_text(int i) const {
    const auto* p = sqlite3_column_text(s_, i);
    if (!p) return {};
    return std::string(reinterpret_cast<const char*>(p),
                       static_cast<std::size_t>(sqlite3_column_bytes(s_, i)));
  }

  // The common shape: bind, step once, expect completion.
  std::expected<void, Error> run(std::string_view what) {
    if (!prepared()) return std::unexpected(sql_error(db_, what));
    const int rc = step();
    if (rc != SQLITE_DONE && rc != SQLITE_ROW) return std::unexpected(sql_error(db_, what));
    return {};
  }

 private:
  sqlite3* db_ = nullptr;
  sqlite3_stmt* s_ = nullptr;
  int rc_ = SQLITE_ERROR;
};

std::expected<void, Error> exec(sqlite3* db, std::string_view sql, std::string_view what) {
  char* err = nullptr;
  const int rc = sqlite3_exec(db, std::string(sql).c_str(), nullptr, nullptr, &err);
  if (rc != SQLITE_OK) {
    const std::string detail = err ? err : "unknown sqlite error";
    sqlite3_free(err);
    Error e = sql_error(db, what);
    e.message = std::string(what) + ": " + detail;
    return std::unexpected(e);
  }
  return {};
}

std::expected<int, Error> user_version(sqlite3* db) {
  Stmt s(db, "PRAGMA user_version");
  if (!s.prepared()) return std::unexpected(sql_error(db, "read schema version"));
  if (s.step() != SQLITE_ROW) return std::unexpected(sql_error(db, "read schema version"));
  return static_cast<int>(s.col_i64(0));
}

std::expected<int, Error> migrate(sqlite3* db) {
  auto version = user_version(db);
  if (!version) return std::unexpected(version.error());

  if (*version > kSchemaVersion) {
    return std::unexpected(Error{
        ErrorClass::config,
        "control state was written by a newer lightbytes (schema v" + std::to_string(*version) +
            ", this binary knows v" + std::to_string(kSchemaVersion) +
            "); point --state at a different file or upgrade the binary"});
  }
  if (*version == kSchemaVersion) return *version;

  // One transaction per migration run: a half-applied schema is worse than none,
  // and DDL is transactional in SQLite.
  if (auto ok = exec(db, "BEGIN IMMEDIATE", "begin migration"); !ok) {
    return std::unexpected(ok.error());
  }
  if (*version < 1) {
    if (auto ok = exec(db, kSchemaV1, "create schema v1"); !ok) {
      (void)exec(db, "ROLLBACK", "rollback migration");
      return std::unexpected(ok.error());
    }
  }
  // Later versions append their steps here, additively, guarded the same way.

  if (auto ok = exec(db, "PRAGMA user_version = " + std::to_string(kSchemaVersion),
                     "stamp schema version");
      !ok) {
    (void)exec(db, "ROLLBACK", "rollback migration");
    return std::unexpected(ok.error());
  }
  if (auto ok = exec(db, "COMMIT", "commit migration"); !ok) {
    (void)exec(db, "ROLLBACK", "rollback migration");
    return std::unexpected(ok.error());
  }
  return kSchemaVersion;
}

JobRow read_job(const Stmt& s) {
  JobRow r;
  r.id = s.col_i64(0);
  r.pipeline_id = s.col_i64(1);
  r.verb = s.col_text(2);
  r.argv_json = s.col_text(3);
  r.state = job_state_from(s.col_text(4)).value_or(JobState::orphaned);
  r.pid = static_cast<int>(s.col_i64(5));
  r.started_at = s.col_i64(6);
  r.pid_start_tick = static_cast<std::uint64_t>(s.col_i64(7));
  r.ended_at = s.col_opt_i64(8);
  r.exit_code = s.col_opt_int(9);
  r.term_signal = s.col_opt_int(10);
  r.stop_requested = s.col_i64(11) != 0;
  return r;
}

constexpr const char* kJobColumns =
    "id, pipeline_id, verb, argv_json, state, pid, started_at, pid_start_tick, "
    "ended_at, exit_code, term_signal, stop_requested";

}  // namespace

std::string_view to_string(JobState s) {
  switch (s) {
    case JobState::running: return "running";
    case JobState::exited: return "exited";
    case JobState::signalled: return "signalled";
    case JobState::orphaned: return "orphaned";
  }
  return "orphaned";
}

std::optional<JobState> job_state_from(std::string_view s) {
  if (s == "running") return JobState::running;
  if (s == "exited") return JobState::exited;
  if (s == "signalled") return JobState::signalled;
  if (s == "orphaned") return JobState::orphaned;
  return std::nullopt;
}

std::expected<Store, Error> Store::open(const std::string& path) {
  sqlite3* db = nullptr;
  const int rc = sqlite3_open_v2(path.c_str(), &db,
                                 SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE | SQLITE_OPEN_FULLMUTEX,
                                 nullptr);
  if (rc != SQLITE_OK) {
    Error e = sql_error(db, "open control state " + path);
    if (db) sqlite3_close(db);
    return std::unexpected(e);
  }

  // WAL so a reader (the HTTP thread) never blocks a writer (a log reader), and
  // a busy timeout so the ones that do contend wait rather than fail. Foreign
  // keys are off by default in SQLite and the cascades above depend on them.
  for (const char* pragma : {"PRAGMA journal_mode = WAL", "PRAGMA synchronous = NORMAL",
                             "PRAGMA foreign_keys = ON", "PRAGMA busy_timeout = 5000"}) {
    if (auto ok = exec(db, pragma, std::string("configure: ") + pragma); !ok) {
      sqlite3_close(db);
      return std::unexpected(ok.error());
    }
  }

  auto version = migrate(db);
  if (!version) {
    sqlite3_close(db);
    return std::unexpected(version.error());
  }

  Store s;
  s.db_ = db;
  s.schema_version_ = *version;
  return s;
}

Store::Store(Store&& o) noexcept {
  std::lock_guard<std::mutex> lk(o.mu_);
  db_ = std::exchange(o.db_, nullptr);
  schema_version_ = o.schema_version_;
}

Store& Store::operator=(Store&& o) noexcept {
  if (this != &o) {
    std::scoped_lock lk(mu_, o.mu_);
    if (db_) sqlite3_close(db_);
    db_ = std::exchange(o.db_, nullptr);
    schema_version_ = o.schema_version_;
  }
  return *this;
}

Store::~Store() {
  if (db_) sqlite3_close(db_);
}

int Store::schema_version() const { return schema_version_; }

std::expected<void, Error> Store::put_setting(std::string_view key, std::string_view value) {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_,
         "INSERT INTO setting(key, value) VALUES(?1, ?2) "
         "ON CONFLICT(key) DO UPDATE SET value = excluded.value");
  s.text(1, key).text(2, value);
  return s.run("write setting");
}

std::expected<std::optional<std::string>, Error> Store::setting(std::string_view key) const {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_, "SELECT value FROM setting WHERE key = ?1");
  if (!s.prepared()) return std::unexpected(sql_error(db_, "read setting"));
  s.text(1, key);
  const int rc = s.step();
  if (rc == SQLITE_ROW) return std::optional<std::string>(s.col_text(0));
  if (rc == SQLITE_DONE) return std::optional<std::string>{};
  return std::unexpected(sql_error(db_, "read setting"));
}

std::expected<std::vector<std::pair<std::string, std::string>>, Error> Store::settings() const {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_, "SELECT key, value FROM setting ORDER BY key");
  if (!s.prepared()) return std::unexpected(sql_error(db_, "list settings"));
  std::vector<std::pair<std::string, std::string>> out;
  int rc;
  while ((rc = s.step()) == SQLITE_ROW) out.emplace_back(s.col_text(0), s.col_text(1));
  if (rc != SQLITE_DONE) return std::unexpected(sql_error(db_, "list settings"));
  return out;
}

std::expected<std::int64_t, Error> Store::put_pipeline(const PipelineRow& row) {
  std::lock_guard<std::mutex> lk(mu_);
  {
    Stmt s(db_,
           "INSERT INTO pipeline(name, config_path, config_toml, created_at) "
           "VALUES(?1, ?2, ?3, ?4) "
           "ON CONFLICT(name) DO UPDATE SET config_path = excluded.config_path, "
           "                                config_toml = excluded.config_toml");
    s.text(1, row.name)
        .text(2, row.config_path)
        .text(3, row.config_toml)
        .i64(4, row.created_at != 0 ? row.created_at : now_epoch());
    if (auto ok = s.run("register pipeline"); !ok) return std::unexpected(ok.error());
  }
  // Read the id back rather than using last_insert_rowid(), which is not set on
  // the UPDATE branch of an upsert — it would return the previous insert's id,
  // or zero on a fresh connection.
  Stmt g(db_, "SELECT id FROM pipeline WHERE name = ?1");
  if (!g.prepared()) return std::unexpected(sql_error(db_, "register pipeline"));
  g.text(1, row.name);
  if (g.step() != SQLITE_ROW) return std::unexpected(sql_error(db_, "register pipeline"));
  return g.col_i64(0);
}

std::expected<std::vector<PipelineRow>, Error> Store::pipelines() const {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_, "SELECT id, name, config_path, config_toml, created_at FROM pipeline ORDER BY name");
  if (!s.prepared()) return std::unexpected(sql_error(db_, "list pipelines"));
  std::vector<PipelineRow> out;
  int rc;
  while ((rc = s.step()) == SQLITE_ROW) {
    out.push_back(PipelineRow{s.col_i64(0), s.col_text(1), s.col_text(2), s.col_text(3),
                              s.col_i64(4)});
  }
  if (rc != SQLITE_DONE) return std::unexpected(sql_error(db_, "list pipelines"));
  return out;
}

std::expected<std::optional<PipelineRow>, Error> Store::pipeline(std::int64_t id) const {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_, "SELECT id, name, config_path, config_toml, created_at FROM pipeline WHERE id = ?1");
  if (!s.prepared()) return std::unexpected(sql_error(db_, "read pipeline"));
  s.i64(1, id);
  const int rc = s.step();
  if (rc == SQLITE_DONE) return std::optional<PipelineRow>{};
  if (rc != SQLITE_ROW) return std::unexpected(sql_error(db_, "read pipeline"));
  return std::optional<PipelineRow>(
      PipelineRow{s.col_i64(0), s.col_text(1), s.col_text(2), s.col_text(3), s.col_i64(4)});
}

std::expected<std::optional<PipelineRow>, Error> Store::pipeline_by_name(
    std::string_view name) const {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_,
         "SELECT id, name, config_path, config_toml, created_at FROM pipeline WHERE name = ?1");
  if (!s.prepared()) return std::unexpected(sql_error(db_, "read pipeline"));
  s.text(1, name);
  const int rc = s.step();
  if (rc == SQLITE_DONE) return std::optional<PipelineRow>{};
  if (rc != SQLITE_ROW) return std::unexpected(sql_error(db_, "read pipeline"));
  return std::optional<PipelineRow>(
      PipelineRow{s.col_i64(0), s.col_text(1), s.col_text(2), s.col_text(3), s.col_i64(4)});
}

std::expected<void, Error> Store::delete_pipeline(std::int64_t id) {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_, "DELETE FROM pipeline WHERE id = ?1");
  s.i64(1, id);
  return s.run("delete pipeline");
}

std::expected<std::int64_t, Error> Store::begin_job(const JobRow& row) {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_,
         "INSERT INTO job(pipeline_id, verb, argv_json, state, pid, started_at, pid_start_tick) "
         "VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7)");
  s.i64(1, row.pipeline_id)
      .text(2, row.verb)
      .text(3, row.argv_json.empty() ? "[]" : row.argv_json)
      .text(4, to_string(row.state))
      .i64(5, row.pid)
      .i64(6, row.started_at != 0 ? row.started_at : now_epoch())
      .i64(7, static_cast<std::int64_t>(row.pid_start_tick));
  if (auto ok = s.run("record job"); !ok) return std::unexpected(ok.error());
  return sqlite3_last_insert_rowid(db_);
}

std::expected<void, Error> Store::record_pid(std::int64_t job_id, int pid,
                                             std::uint64_t start_tick) {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_, "UPDATE job SET pid = ?2, pid_start_tick = ?3 WHERE id = ?1");
  s.i64(1, job_id).i64(2, pid).i64(3, static_cast<std::int64_t>(start_tick));
  return s.run("record job pid");
}

std::expected<void, Error> Store::finish_job(std::int64_t job_id, const JobOutcome& outcome) {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_,
         "UPDATE job SET state = ?2, ended_at = ?3, exit_code = ?4, term_signal = ?5 "
         "WHERE id = ?1");
  s.i64(1, job_id)
      .text(2, to_string(outcome.state))
      .i64(3, now_epoch())
      .opt_i64(4, outcome.exit_code ? std::optional<std::int64_t>(*outcome.exit_code)
                                    : std::nullopt)
      .opt_i64(5, outcome.term_signal ? std::optional<std::int64_t>(*outcome.term_signal)
                                      : std::nullopt);
  return s.run("finish job");
}

std::expected<void, Error> Store::mark_stop_requested(std::int64_t job_id) {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_, "UPDATE job SET stop_requested = 1 WHERE id = ?1");
  s.i64(1, job_id);
  return s.run("mark job stopping");
}

std::expected<std::vector<JobRow>, Error> Store::jobs(const JobQuery& q) const {
  std::lock_guard<std::mutex> lk(mu_);
  std::string sql = std::string("SELECT ") + kJobColumns + " FROM job WHERE 1 = 1";
  if (q.pipeline_id) sql += " AND pipeline_id = ?1";
  if (q.state) sql += " AND state = ?2";
  sql += " ORDER BY id DESC LIMIT ?3";

  Stmt s(db_, sql);
  if (!s.prepared()) return std::unexpected(sql_error(db_, "list jobs"));
  if (q.pipeline_id) s.i64(1, *q.pipeline_id);
  if (q.state) s.text(2, to_string(*q.state));
  s.i64(3, q.limit > 0 ? q.limit : 100);

  std::vector<JobRow> out;
  int rc;
  while ((rc = s.step()) == SQLITE_ROW) out.push_back(read_job(s));
  if (rc != SQLITE_DONE) return std::unexpected(sql_error(db_, "list jobs"));
  return out;
}

std::expected<std::optional<JobRow>, Error> Store::job(std::int64_t job_id) const {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_, std::string("SELECT ") + kJobColumns + " FROM job WHERE id = ?1");
  if (!s.prepared()) return std::unexpected(sql_error(db_, "read job"));
  s.i64(1, job_id);
  const int rc = s.step();
  if (rc == SQLITE_DONE) return std::optional<JobRow>{};
  if (rc != SQLITE_ROW) return std::unexpected(sql_error(db_, "read job"));
  return std::optional<JobRow>(read_job(s));
}

std::expected<std::vector<JobRow>, Error> Store::running_jobs() const {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_, std::string("SELECT ") + kJobColumns + " FROM job WHERE state = 'running' ORDER BY id");
  if (!s.prepared()) return std::unexpected(sql_error(db_, "list running jobs"));
  std::vector<JobRow> out;
  int rc;
  while ((rc = s.step()) == SQLITE_ROW) out.push_back(read_job(s));
  if (rc != SQLITE_DONE) return std::unexpected(sql_error(db_, "list running jobs"));
  return out;
}

std::expected<void, Error> Store::append_log(std::int64_t job_id, LogStream stream,
                                             std::string_view line, int cap) {
  const int effective_cap = cap > 0 ? cap : 1;
  std::lock_guard<std::mutex> lk(mu_);
  {
    // seq is derived from the surviving maximum, not from a count, so trimming
    // below never rewinds it — `after_seq` pagination stays monotonic across a
    // trim, and a client polling the tail cannot be sent the same seq twice.
    Stmt s(db_,
           "INSERT INTO job_log(job_id, seq, stream, line) VALUES(?1, "
           "  (SELECT COALESCE(MAX(seq), 0) + 1 FROM job_log WHERE job_id = ?1), ?2, ?3)");
    s.i64(1, job_id).text(2, stream == LogStream::out ? "out" : "err").text(3, line);
    if (auto ok = s.run("append job log"); !ok) return std::unexpected(ok.error());
  }
  Stmt trim(db_,
            "DELETE FROM job_log WHERE job_id = ?1 AND seq <= "
            "  (SELECT MAX(seq) FROM job_log WHERE job_id = ?1) - ?2");
  trim.i64(1, job_id).i64(2, effective_cap);
  return trim.run("trim job log");
}

std::expected<std::vector<LogLine>, Error> Store::log(std::int64_t job_id, std::int64_t after_seq,
                                                      int limit) const {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_,
         "SELECT seq, stream, line FROM job_log WHERE job_id = ?1 AND seq > ?2 "
         "ORDER BY seq LIMIT ?3");
  if (!s.prepared()) return std::unexpected(sql_error(db_, "read job log"));
  s.i64(1, job_id).i64(2, after_seq).i64(3, limit > 0 ? limit : 1000);
  std::vector<LogLine> out;
  int rc;
  while ((rc = s.step()) == SQLITE_ROW) {
    out.push_back(LogLine{s.col_i64(0),
                          s.col_text(1) == "err" ? LogStream::err : LogStream::out, s.col_text(2)});
  }
  if (rc != SQLITE_DONE) return std::unexpected(sql_error(db_, "read job log"));
  return out;
}

std::expected<void, Error> Store::put_recon(const ReconRow& row) {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_,
         "INSERT INTO recon_run(job_id, mode, left_uri, right_uri, table_name, verdict, "
         "                      findings_json) VALUES(?1, ?2, ?3, ?4, ?5, ?6, ?7) "
         "ON CONFLICT(job_id) DO UPDATE SET verdict = excluded.verdict, "
         "                                  findings_json = excluded.findings_json");
  s.i64(1, row.job_id)
      .text(2, row.mode)
      .text(3, row.left_uri)
      .text(4, row.right_uri)
      .text(5, row.table_name)
      .text(6, row.verdict)
      .text(7, row.findings_json);
  return s.run("record recon result");
}

std::expected<std::optional<ReconRow>, Error> Store::recon(std::int64_t job_id) const {
  std::lock_guard<std::mutex> lk(mu_);
  Stmt s(db_,
         "SELECT job_id, mode, left_uri, right_uri, table_name, verdict, findings_json "
         "FROM recon_run WHERE job_id = ?1");
  if (!s.prepared()) return std::unexpected(sql_error(db_, "read recon result"));
  s.i64(1, job_id);
  const int rc = s.step();
  if (rc == SQLITE_DONE) return std::optional<ReconRow>{};
  if (rc != SQLITE_ROW) return std::unexpected(sql_error(db_, "read recon result"));
  return std::optional<ReconRow>(ReconRow{s.col_i64(0), s.col_text(1), s.col_text(2), s.col_text(3),
                                          s.col_text(4), s.col_text(5), s.col_text(6)});
}

}  // namespace lb::control
