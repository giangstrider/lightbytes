// The receive-and-apply loop, driven against fakes.
//
// These pin the ordering rules that make the exactly-once effect work, and that
// no rig can observe directly because a rig only sees the outcome:
//
//   * a position is acknowledged to the source only after the sink has applied;
//   * a watermark is never reported while the source still holds rows, even
//     though "no batches pending" looks caught up from the outside;
//   * a sink failing to advance an idle watermark is a deferral, not a death.
//
// Getting any of these wrong loses data on the next hard kill, which is exactly
// the sort of thing that stays invisible until it isn't.

#include "lb/pipeline.hpp"

#include <atomic>
#include <chrono>
#include <memory>
#include <span>
#include <thread>
#include <string>
#include <vector>

#include "lb/relation.hpp"
#include "lb/sink/sink.hpp"
#include "lb/source/source.hpp"
#include "lb_test.hpp"

namespace {

using lb::BatchPtr;
using lb::ColumnBatch;
using lb::Lsn;
using lb::Op;
using lb::Position;
using lb::RelationInfo;
using lb::sink::ApplyStats;

lb::RelationInfo users() {
  lb::RelationDescriptor r;
  r.rel_id = 16384;
  r.ns = "public";
  r.name = "users";
  r.replident = 'd';
  r.columns.push_back({.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true});
  lb::RelationCache cache;
  (void)cache.apply(r);
  return *cache.find(16384);
}

// Returns the mutable batch so a test can stamp a commit position on it, which is what
// a non-Postgres source does at its seal point.
std::shared_ptr<ColumnBatch> one_row(const RelationInfo& rel, std::uint64_t lsn) {
  auto b = std::make_shared<ColumnBatch>(rel, lsn);
  static std::string id = "1";
  b->append(Op::insert, Lsn{lsn}, 0, 0,
            {{.kind = lb::CellKind::text,
              .data = std::span<const std::byte>(reinterpret_cast<const std::byte*>(id.data()),
                                                 id.size())}});
  b->seal();
  return b;
}

// A scripted source: each poll returns the next queued event.
class FakeSource final : public lb::source::ISource {
 public:
  std::vector<lb::source::SourceEvent> script;
  std::size_t next_index = 0;
  Position end;
  std::uint64_t held_rows = 0;
  bool in_txn = false;
  // Every position handed back, in order — the acknowledgement trail.
  std::vector<std::string> acked;
  int idle_calls = 0;

  std::expected<lb::source::StartInfo, lb::Error> start(const Position&,
                                                        const std::atomic<bool>&) override {
    return lb::source::StartInfo{.end_position = end, .notes = {}};
  }
  std::expected<lb::source::SourceEvent, lb::Error> poll(std::chrono::milliseconds) override {
    if (next_index < script.size()) return std::move(script[next_index++]);
    return lb::source::SourceEvent{};
  }
  lb::source::SourceEvent flush() override { return {}; }
  void acknowledge(const Position& p) override { acked.push_back(p.to_string()); }
  void on_idle(std::chrono::steady_clock::time_point) override { ++idle_calls; }
  Position end_position() const override { return end; }
  std::uint64_t buffered_rows() const override { return held_rows; }
  bool in_transaction() const override { return in_txn; }
  void set_seal_policy(const lb::SealPolicy&) override {}
  std::expected<void, lb::Error> finish() override { return {}; }
};

class FakeSink final : public lb::sink::ISink {
 public:
  Position watermark;
  std::vector<std::size_t> apply_calls;  // batch count per apply
  std::vector<std::string> advanced;     // positions passed to advance_watermark
  std::vector<std::string> ensured;      // relations passed to ensure_target_table
  bool advance_fails = false;
  // Mirrors PostgresSink: for a non-Postgres source the applied position is the one the
  // batch recorded at commit, not an LSN synthesised from the last row.
  bool report_commit_position = false;
  bool allow_redirect = true;
  // Recorded at each apply, so a test can prove the source was not told anything
  // before the sink was asked.
  std::vector<std::size_t> acks_seen_at_apply;
  const FakeSource* source = nullptr;

  std::expected<void, lb::Error> ensure_metadata() override { return {}; }
  std::expected<Position, lb::Error> read_watermark() override { return watermark; }
  std::expected<ApplyStats, lb::Error> apply(const std::vector<BatchPtr>& batches) override {
    if (source != nullptr) acks_seen_at_apply.push_back(source->acked.size());
    apply_calls.push_back(batches.size());
    ApplyStats st;
    st.batches = batches.size();
    for (const auto& b : batches) {
      st.rows_in += b->rows();
      st.rows_applied += b->rows();
      watermark = report_commit_position ? b->commit_position() : Position::pg(b->last_lsn());
    }
    st.watermark = watermark;
    return st;
  }
  std::expected<void, lb::Error> advance_watermark(const Position& p) override {
    if (advance_fails) {
      return std::unexpected(lb::Error{lb::ErrorClass::sink_apply, "destination unavailable"});
    }
    advanced.push_back(p.to_string());
    watermark = p;
    return {};
  }
  std::expected<void, lb::Error> ensure_target_table(const RelationInfo& rel) override {
    ensured.push_back(rel.qualified_name());
    return {};
  }
  bool set_redirect(lb::sink::RelationRedirect) override { return allow_redirect; }
  std::string describe() const override { return "fake"; }
};

lb::PipelineOptions caught_up_opts() {
  lb::PipelineOptions o;
  o.stop_when_caught_up = true;
  o.admin_port = 0;
  o.static_sizing = true;
  return o;
}

}  // namespace

LB_TEST(loop_acknowledges_only_after_the_sink_has_applied) {
  const auto rel = users();
  FakeSource src;
  src.end = Position::pg(Lsn{500});
  lb::source::SourceEvent ev;
  ev.frames = 1;
  ev.sealed.push_back(one_row(rel, 500));
  src.script.push_back(std::move(ev));

  FakeSink dst;
  dst.source = &src;
  std::atomic<bool> stop{false};
  const auto stats = lb::run_pipeline_loop(src, dst, caught_up_opts(), stop, lb::Position::pg(Lsn{500}), {});

  LB_CHECK(stats.has_value());
  LB_CHECK(dst.apply_calls.size() == 1);
  // The sink saw zero acknowledgements outstanding when it was asked to apply:
  // the slot cannot move before the data is durable (invariant 1).
  LB_CHECK(dst.acks_seen_at_apply.size() == 1);
  if (!dst.acks_seen_at_apply.empty()) LB_CHECK(dst.acks_seen_at_apply[0] == 0);
  // ...and afterwards it was told where durability now reaches.
  LB_CHECK(!src.acked.empty());
  if (!src.acked.empty()) LB_CHECK(src.acked.back() == Lsn{500}.to_string());
}

LB_TEST(loop_does_not_advance_while_the_source_still_holds_rows) {
  // The trap CLAUDE.md names: no batches pending and not inside a transaction,
  // yet the source is holding committed rows in an unsealed batch. Advancing here
  // reports a position covering rows that exist only in memory.
  FakeSource src;
  src.end = Position::pg(Lsn{900});
  src.held_rows = 7;  // sealed nothing, but holding rows
  FakeSink dst;
  std::atomic<bool> stop{false};
  auto opts = caught_up_opts();
  opts.stop_after_rows = 0;

  // Nothing will ever seal, so stop the loop from the outside after it has had
  // ample opportunity to (wrongly) advance.
  std::thread stopper([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    stop.store(true);
  });
  const auto stats = lb::run_pipeline_loop(src, dst, opts, stop, lb::Position::pg(Lsn{900}), {});
  stopper.join();

  LB_CHECK(stats.has_value());
  LB_CHECK(dst.advanced.empty());
  LB_CHECK(src.acked.empty());
  // It did keep giving the source its idle hook, though — a held batch must not
  // starve the heartbeat.
  LB_CHECK(src.idle_calls > 0);
}

LB_TEST(loop_does_not_advance_while_a_transaction_is_open) {
  FakeSource src;
  src.end = Position::pg(Lsn{900});
  src.in_txn = true;
  FakeSink dst;
  std::atomic<bool> stop{false};
  std::thread stopper([&] {
    std::this_thread::sleep_for(std::chrono::milliseconds(300));
    stop.store(true);
  });
  const auto stats = lb::run_pipeline_loop(src, dst, caught_up_opts(), stop, lb::Position::pg(Lsn{900}), {});
  stopper.join();

  LB_CHECK(stats.has_value());
  LB_CHECK(dst.advanced.empty());
}

LB_TEST(loop_advances_an_idle_watermark_to_the_source_end) {
  FakeSource src;
  src.end = Position::pg(Lsn{1234});
  FakeSink dst;
  std::atomic<bool> stop{false};
  // catch_up_target below end, so the first caught-up moment ends the loop.
  const auto stats = lb::run_pipeline_loop(src, dst, caught_up_opts(), stop, lb::Position::pg(Lsn{1000}), {});

  LB_CHECK(stats.has_value());
  LB_CHECK(dst.advanced.size() == 1);
  if (!dst.advanced.empty()) LB_CHECK(dst.advanced[0] == Lsn{1234}.to_string());
  // Destination first, slot second, and only to what the destination recorded.
  LB_CHECK(src.acked.size() == 1);
  if (!src.acked.empty()) LB_CHECK(src.acked[0] == Lsn{1234}.to_string());
}

LB_TEST(loop_treats_a_failed_idle_advance_as_a_deferral) {
  // Bookkeeping, not data: a sink blip must not kill an otherwise idle pipeline,
  // and the slot must simply not move.
  FakeSource src;
  src.end = Position::pg(Lsn{1234});
  FakeSink dst;
  dst.advance_fails = true;
  std::atomic<bool> stop{false};
  const auto stats = lb::run_pipeline_loop(src, dst, caught_up_opts(), stop, lb::Position::pg(Lsn{1000}), {});

  LB_CHECK(stats.has_value());  // not an error
  LB_CHECK(dst.advanced.empty());
  LB_CHECK(src.acked.empty());  // the slot did not move
}

LB_TEST(loop_applies_pending_before_preparing_a_truncated_relation) {
  // TRUNCATE must not overtake the rows that preceded it: everything buffered is
  // applied first, and only then is the destination table touched.
  const auto rel = users();
  FakeSource src;
  src.end = Position::pg(Lsn{600});
  lb::source::SourceEvent ev;
  ev.frames = 1;
  ev.sealed.push_back(one_row(rel, 600));
  static const RelationInfo held = users();
  ev.truncated.push_back(&held);
  src.script.push_back(std::move(ev));

  FakeSink dst;
  std::atomic<bool> stop{false};
  const auto stats = lb::run_pipeline_loop(src, dst, caught_up_opts(), stop, lb::Position::pg(Lsn{600}), {});

  LB_CHECK(stats.has_value());
  LB_CHECK(dst.ensured.size() == 1);
  if (!dst.ensured.empty()) LB_CHECK(dst.ensured[0] == "public.users");
}

LB_TEST(loop_reports_rows_and_frames_from_the_source) {
  const auto rel = users();
  FakeSource src;
  src.end = Position::pg(Lsn{700});
  for (std::uint64_t lsn : {500ULL, 600ULL, 700ULL}) {
    lb::source::SourceEvent ev;
    ev.frames = 1;
    ev.sealed.push_back(one_row(rel, lsn));
    src.script.push_back(std::move(ev));
  }
  FakeSink dst;
  std::atomic<bool> stop{false};
  const auto stats = lb::run_pipeline_loop(src, dst, caught_up_opts(), stop, lb::Position::pg(Lsn{700}), {});

  LB_CHECK(stats.has_value());
  if (stats) {
    LB_CHECK(stats->frames == 3);
    LB_CHECK(stats->rows_in == 3);
    LB_CHECK(stats->rows_applied == 3);
    LB_CHECK(stats->watermark.ordinal() == 700);
  }
}

// The bug these pin cost a whole debugging session and produced no error at all.
//
// The loop used to hold its watermark as an `Lsn`. A MySQL binlog ordinal written into
// that (and into the destination's `pg_lsn` column) came back as a Postgres LSN —
// ordinal 1530 read back as `0/5FA` — which then satisfied the sink's replay guard for
// every real ordinal below it. Observed result: `frames=14217 rows_applied=0`, exit 0.
//
// So: a source's position must move through the loop unchanged, kind and detail intact,
// and the loop must never fabricate one of its own kind. (The remaining half of that
// bug — what `start()` is handed to resume from — lives in `run_pipeline`, above this
// seam, and is covered by the MySQL rig's restart phase rather than here.)

LB_TEST(loop_carries_a_non_postgres_position_through_apply_and_acknowledge) {
  const auto rel = users();
  const std::string gtids = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-9";
  const auto committed = Position::mysql((7ULL << 40) | 4096ULL, gtids);

  FakeSource src;
  // Stamped before the batch becomes const, exactly as MySqlSource does at XID.
  auto b = one_row(rel, 500);
  b->set_commit_position(committed);
  lb::source::SourceEvent ev;
  ev.frames = 1;
  ev.sealed.push_back(std::move(b));
  src.script.push_back(std::move(ev));
  src.end = committed;

  FakeSink dst;
  dst.report_commit_position = true;
  std::atomic<bool> stop{false};
  const auto stats = lb::run_pipeline_loop(src, dst, caught_up_opts(), stop, committed, {});
  LB_CHECK(stats.has_value());
  if (stats) {
    // Not `Position::pg(...)` of the ordinal, which is what the Lsn-typed loop produced.
    LB_CHECK(stats->watermark.kind() == lb::PositionKind::mysql_binlog);
    LB_CHECK(stats->watermark.detail() == gtids);
    LB_CHECK(stats->rows_applied == 1);
  }
  // And the source is acknowledged with something it can actually act on.
  LB_CHECK(!src.acked.empty());
  if (!src.acked.empty()) LB_CHECK(src.acked.back() == committed.to_string());
}

LB_TEST(loop_idle_advance_preserves_the_source_position_kind) {
  FakeSource src;
  FakeSink dst;
  const std::string gtids = "3e11fa47-71ca-11e1-9e33-c80aa9429562:1-40";
  // Nothing to apply, but the source's log has moved on: the idle path advances, and
  // what it persists has to be the source's own position — an ordinal alone cannot be
  // resumed from, and stamped with the wrong kind it becomes a false replay guard.
  const auto ahead = Position::mysql((9ULL << 40) | 77ULL, gtids);
  src.end = ahead;
  std::atomic<bool> stop{false};
  const auto stats = lb::run_pipeline_loop(src, dst, caught_up_opts(), stop, ahead, {});
  LB_CHECK(stats.has_value());
  LB_CHECK(dst.watermark.kind() == lb::PositionKind::mysql_binlog);
  LB_CHECK(dst.watermark.detail() == gtids);
  LB_CHECK(!dst.advanced.empty());
  if (!dst.advanced.empty()) LB_CHECK(dst.advanced.back() == ahead.to_string());
  // The source is told the same thing, so its own retention feedback matches.
  LB_CHECK(!src.acked.empty());
  if (!src.acked.empty()) LB_CHECK(src.acked.back() == ahead.to_string());
}
