// Object-store sink: key layout and the progress object.
//
// These are the parts a rig cannot see. The rig proves the data comes back
// correctly; it cannot prove *why* the layout is safe. The two decisions worth
// pinning:
//
//   - the schema directory is keyed on a digest, not on `RelationInfo::epoch`,
//     because epoch is an in-process counter that restarts at 1 — so after a
//     restart two different shapes would land in the same directory and one shape
//     in two, and a dataset reader would see a column set that changes row to row;
//   - a progress object that does not parse is an error, never a zero. Reading it
//     as zero would republish the whole history and could move the watermark
//     backwards, which is the one thing the replay guard cannot survive.

#include "lb/sink/s3.hpp"

#include <algorithm>
#include <cstdio>
#include <string>
#include <vector>

#include "lb/relation.hpp"
#include "lb_test.hpp"

namespace {

lb::RelationInfo relation_with(std::vector<lb::ColumnDescriptor> cols, std::string name = "users") {
  lb::RelationDescriptor r;
  r.rel_id = 16384;
  r.ns = "public";
  r.name = std::move(name);
  r.columns = std::move(cols);
  lb::RelationCache cache;
  (void)cache.apply(r);
  return *cache.find(16384);
}

lb::RelationInfo users() {
  return relation_with({{.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true},
                        {.name = "email", .source_type_id = 25, .source_type_mod = -1}});
}

}  // namespace

LB_TEST(s3_schema_fingerprint_tracks_shape_not_epoch) {
  const auto base = users();
  // Same shape, different epoch: the epoch must not reach the key, or a restart
  // would refile identical data.
  auto bumped = base;
  bumped.epoch = 47;
  LB_CHECK(lb::sink::schema_fingerprint(base) == lb::sink::schema_fingerprint(bumped));

  // Every real shape change moves it.
  const auto added = relation_with(
      {{.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true},
       {.name = "email", .source_type_id = 25, .source_type_mod = -1},
       {.name = "extra", .source_type_id = 25, .source_type_mod = -1}});
  const auto renamed = relation_with(
      {{.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true},
       {.name = "mail", .source_type_id = 25, .source_type_mod = -1}});
  const auto retyped = relation_with(
      {{.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true},
       {.name = "email", .source_type_id = 1043, .source_type_mod = 255}});
  const auto reordered = relation_with(
      {{.name = "email", .source_type_id = 25, .source_type_mod = -1},
       {.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true}});

  const auto f = lb::sink::schema_fingerprint(base);
  LB_CHECK(lb::sink::schema_fingerprint(added) != f);
  LB_CHECK(lb::sink::schema_fingerprint(renamed) != f);
  LB_CHECK(lb::sink::schema_fingerprint(retyped) != f);
  LB_CHECK(lb::sink::schema_fingerprint(reordered) != f);
  LB_CHECK(f.size() == 8);
}

LB_TEST(s3_keys_sort_chronologically_and_stay_inside_the_prefix) {
  const auto rel = users();
  const auto early = lb::sink::journal_key("lightbytes/", rel, lb::Lsn{0x100}, lb::Lsn{0x200}, 1);
  const auto later = lb::sink::journal_key("lightbytes/", rel, lb::Lsn{0x1000}, lb::Lsn{0x2000}, 2);
  // Zero-padded hex, so a plain lexical listing comes back in position order —
  // which is what lets a reader stream a prefix without sorting it first.
  LB_CHECK(early < later);
  LB_CHECK(early.compare(0, 11, "lightbytes/") == 0);
  // Hive partition syntax, so readers surface the fingerprint as a column — and
  // prefixed, because that column name must not collide with a source column
  // called `schema`.
  LB_CHECK(early.find("/lb_schema=") != std::string::npos);
  LB_CHECK(early.find("public.users/") != std::string::npos);
  LB_CHECK(early.size() > 8 && early.compare(early.size() - 8, 8, ".parquet") == 0);
}

LB_TEST(s3_prefix_gets_a_separator_whether_or_not_it_had_one) {
  const auto rel = users();
  LB_CHECK(lb::sink::journal_key("a/b", rel, lb::Lsn{1}, lb::Lsn{2}, 3).compare(0, 4, "a/b/") == 0);
  LB_CHECK(lb::sink::journal_key("a/b/", rel, lb::Lsn{1}, lb::Lsn{2}, 3).compare(0, 4, "a/b/") == 0);
  // An empty prefix means the bucket root, not a leading slash.
  const auto root = lb::sink::journal_key("", rel, lb::Lsn{1}, lb::Lsn{2}, 3);
  LB_CHECK(root.front() != '/');
}

LB_TEST(s3_names_that_are_not_key_safe_are_escaped) {
  // A table called `odd/name` must not create a directory level, and a space must
  // not break a listing.
  const auto odd = relation_with(
      {{.name = "id", .source_type_id = 20, .source_type_mod = -1, .is_key = true}}, "odd/name x");
  const auto key = lb::sink::journal_key("p/", odd, lb::Lsn{1}, lb::Lsn{2}, 3);
  LB_CHECK(key.find("odd/name") == std::string::npos);
  LB_CHECK(key.find(' ') == std::string::npos);
  // Exactly three separators: prefix, relation dir, schema dir.
  LB_CHECK(std::count(key.begin(), key.end(), '/') == 3);
}

LB_TEST(s3_progress_key_is_one_object_per_pipeline) {
  LB_CHECK(lb::sink::progress_key("lightbytes/", "orders_prod") ==
           "lightbytes/_lb/progress/orders_prod.json");
  // Under the reserved prefix, so it cannot collide with a relation called
  // anything in particular.
  LB_CHECK(lb::sink::progress_key("", "p").find("_lb/progress/") == 0);
}

LB_TEST(s3_progress_object_round_trips_a_64_bit_position) {
  // Past 2^53, which is where a JSON number read as a double stops being exact.
  const lb::Lsn big{9007199254740993ULL};
  const auto doc = lb::sink::progress_json("orders_prod", big, 41, "2026-07-28T00:00:00Z");
  const auto back = lb::sink::parse_progress_json(doc);
  LB_CHECK(back.has_value());
  if (back) LB_CHECK(back->value == big.value);
  // The human-readable form is carried alongside, for whoever opens the object.
  LB_CHECK(doc.find(big.to_string()) != std::string::npos);
  LB_CHECK(doc.find("\"orders_prod\"") != std::string::npos);
}

LB_TEST(s3_progress_object_that_does_not_parse_is_an_error_not_a_zero) {
  for (const char* bad : {"", "not json", "{}", "{\"last_applied_commit_lsn\":null}",
                          "{\"last_applied_commit_lsn\":\"abc\"}", "{\"other\":1}"}) {
    const auto r = lb::sink::parse_progress_json(bad);
    if (r.has_value()) std::printf("    accepted a bad progress object: %s\n", bad);
    LB_CHECK(!r.has_value());
    // sink_apply, not config: the destination is in a state we will not guess past.
    if (!r) LB_CHECK(r.error().cls == lb::ErrorClass::sink_apply);
  }
}

LB_TEST(s3_progress_accepts_a_position_written_either_way) {
  // Numbers are published as strings, but a hand-edited object with a bare number
  // must still be readable rather than rejected on a technicality.
  const auto as_string = lb::sink::parse_progress_json(
      "{\"last_applied_commit_lsn\":\"12345\"}");
  const auto as_number = lb::sink::parse_progress_json("{\"last_applied_commit_lsn\":12345}");
  LB_CHECK(as_string.has_value() && as_number.has_value());
  if (as_string && as_number) LB_CHECK(as_string->value == as_number->value);
}

LB_TEST(s3_sink_refuses_a_resync_redirect) {
  // Resync swaps a shadow table in with a rename under a lock. An object store has
  // no such operation, so the sink says so and `resync` fails loudly rather than
  // publishing one relation into the wrong prefix.
  lb::sink::S3Config cfg;
  cfg.bucket = "b";
  cfg.creds.access_key_id = "AKID";
  cfg.creds.secret_access_key = "SECRET";
  auto sink = lb::sink::S3Sink::open(cfg, "p/", "pipe");
  LB_CHECK(sink.has_value());
  if (sink) {
    LB_CHECK(!sink->set_redirect({}));
    // And it prepares nothing per relation: there is no schema to create.
    LB_CHECK(sink->ensure_target_table(users()).has_value());
    LB_CHECK(sink->describe().find("s3://b/p/") != std::string::npos);
  }
}
