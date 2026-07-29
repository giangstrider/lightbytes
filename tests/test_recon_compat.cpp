// The interchange-compatibility baseline (DESIGN §17.3).
//
// Two verdicts per column pair, and the reason they are separate is pinned here
// rather than only in the design: `float64 -> float64` is perfectly
// interchangeable and not reliably comparable, and `int64 -> int32` is narrowing
// and yet compares exactly for every value that fits. A test suite that only
// checked one axis would accept a matrix that had collapsed them.

#include "lb/recon/compat.hpp"

#include "lb/config.hpp"
#include "lb/recon/endpoint.hpp"

#include "lb_test.hpp"

namespace {

using lb::LogicalKind;
using lb::LogicalType;
using lb::recon::Comparability;
using lb::recon::EndpointKind;
using lb::recon::Interchange;
using lb::recon::TypeRef;
using lb::recon::TypeVerdict;

TypeRef pg(LogicalKind k, std::int32_t p = 0, std::int32_t s = 0,
           std::string_view native = "") {
  return TypeRef{EndpointKind::postgres, LogicalType{k, p, s}, native};
}
TypeRef my(LogicalKind k, std::int32_t p = 0, std::int32_t s = 0,
           std::string_view native = "") {
  return TypeRef{EndpointKind::mysql, LogicalType{k, p, s}, native};
}
TypeRef ch(LogicalKind k, std::int32_t p = 0, std::int32_t s = 0,
           std::string_view native = "") {
  return TypeRef{EndpointKind::clickhouse, LogicalType{k, p, s}, native};
}

Interchange ic(const TypeRef& l, const TypeRef& r) { return lb::recon::classify(l, r).interchange; }
Comparability cmp(const TypeRef& l, const TypeRef& r) {
  return lb::recon::classify(l, r).comparability;
}

}  // namespace

// --- the pair that proves the two axes are independent ---------------------

LB_TEST(recon_float_is_interchangeable_and_not_comparable) {
  // Same kind, different engines: nothing is lost moving the value, and yet no
  // exact comparison is available. Collapsing the verdicts would have to call
  // this either "fine" or "broken", and both are wrong.
  LB_CHECK(ic(pg(LogicalKind::float64), ch(LogicalKind::float64)) == Interchange::identical);
  LB_CHECK(cmp(pg(LogicalKind::float64), ch(LogicalKind::float64)) == Comparability::approximate);
}

LB_TEST(recon_narrowing_can_still_be_exactly_comparable) {
  // The converse: values may be lost, but whatever survives compares exactly.
  LB_CHECK(ic(pg(LogicalKind::int64), ch(LogicalKind::int32)) == Interchange::narrowing);
  LB_CHECK(cmp(pg(LogicalKind::int64), ch(LogicalKind::int32)) == Comparability::exact);
}

// --- the same-engine shortcut ----------------------------------------------

LB_TEST(recon_same_engine_same_native_type_is_identical) {
  // The Pg->Pg argument generalised: two columns on one engine with the same
  // declaration have nothing to disagree about, whatever the logical layer says.
  LB_CHECK(ic(pg(LogicalKind::source_native, 0, 0, "hstore"),
              pg(LogicalKind::source_native, 0, 0, "hstore")) == Interchange::identical);
  LB_CHECK(ic(pg(LogicalKind::decimal, 12, 2, "numeric(12,2)"),
              pg(LogicalKind::decimal, 12, 2, "numeric(12,2)")) == Interchange::identical);
  LB_CHECK(cmp(pg(LogicalKind::decimal, 12, 2, "numeric(12,2)"),
               pg(LogicalKind::decimal, 12, 2, "numeric(12,2)")) == Comparability::exact);
}

LB_TEST(recon_same_native_type_on_two_engines_is_not_the_shortcut) {
  // "String" means one thing in ClickHouse and nothing in Postgres; the spelling
  // matching across engines must not be mistaken for the types matching.
  const auto v = lb::recon::classify(pg(LogicalKind::string, 0, 0, "text"),
                                     ch(LogicalKind::string, 0, 0, "text"));
  LB_CHECK(v.interchange == Interchange::identical);
  LB_CHECK(v.comparability == Comparability::exact);
}

LB_TEST(recon_same_engine_shortcut_still_flags_floats) {
  // Two float8 columns on one server render identically, but the shortcut must
  // not launder a float into `exact` — a 1-ULP difference is a real difference
  // and the tolerance is what decides whether it matters.
  LB_CHECK(cmp(pg(LogicalKind::float64, 0, 0, "double precision"),
               pg(LogicalKind::float64, 0, 0, "double precision")) == Comparability::approximate);
}

// --- integers ---------------------------------------------------------------

LB_TEST(recon_integer_widening_and_narrowing) {
  LB_CHECK(ic(pg(LogicalKind::int16), ch(LogicalKind::int32)) == Interchange::widening);
  LB_CHECK(ic(pg(LogicalKind::int32), ch(LogicalKind::int64)) == Interchange::widening);
  LB_CHECK(ic(pg(LogicalKind::int64), ch(LogicalKind::int16)) == Interchange::narrowing);
  LB_CHECK(ic(pg(LogicalKind::int32), ch(LogicalKind::int32)) == Interchange::identical);
}

LB_TEST(recon_integer_into_float_separates_lossless_from_approximating) {
  // int32 fits a double exactly; int64 does not, above 2^53. The second is
  // `approximating` and not `narrowing` on purpose: nothing ever errors.
  LB_CHECK(ic(pg(LogicalKind::int32), ch(LogicalKind::float64)) == Interchange::widening);
  LB_CHECK(ic(pg(LogicalKind::int64), ch(LogicalKind::float64)) == Interchange::approximating);
  LB_CHECK(ic(pg(LogicalKind::decimal, 18, 4), ch(LogicalKind::float64)) ==
           Interchange::approximating);
  // Both are still only comparable within a tolerance.
  LB_CHECK(cmp(pg(LogicalKind::int32), ch(LogicalKind::float64)) == Comparability::approximate);
}

// --- decimals ---------------------------------------------------------------

LB_TEST(recon_decimal_fit_uses_integral_digits_and_scale) {
  // numeric(12,2) holds 10 integral digits and 2 fractional.
  LB_CHECK(ic(pg(LogicalKind::decimal, 12, 2), ch(LogicalKind::decimal, 12, 2)) ==
           Interchange::identical);
  LB_CHECK(ic(pg(LogicalKind::decimal, 12, 2), ch(LogicalKind::decimal, 14, 4)) ==
           Interchange::widening);
  // Same precision, more scale: fewer integral digits, so it narrows even though
  // the precision did not shrink. This is the case a naive precision comparison
  // gets wrong.
  LB_CHECK(ic(pg(LogicalKind::decimal, 12, 2), ch(LogicalKind::decimal, 12, 4)) ==
           Interchange::narrowing);
  LB_CHECK(ic(pg(LogicalKind::decimal, 12, 4), ch(LogicalKind::decimal, 12, 2)) ==
           Interchange::narrowing);
}

LB_TEST(recon_unconstrained_decimal_is_directional) {
  // An unconstrained destination holds anything; an unconstrained source cannot
  // be shown to fit a bounded destination.
  LB_CHECK(ic(pg(LogicalKind::decimal, 12, 2), ch(LogicalKind::decimal, 0, 0)) ==
           Interchange::widening);
  LB_CHECK(ic(pg(LogicalKind::decimal, 0, 0), ch(LogicalKind::decimal, 12, 2)) ==
           Interchange::narrowing);
}

LB_TEST(recon_decimal_is_normalized_not_exact) {
  // Postgres renders 10.50, MySQL's CAST pads to the declared scale, ClickHouse
  // keeps it too. The canonical form trims, so the comparison depends on it.
  LB_CHECK(cmp(pg(LogicalKind::decimal, 12, 2), ch(LogicalKind::decimal, 12, 2)) ==
           Comparability::normalized);
}

// --- strings ----------------------------------------------------------------

LB_TEST(recon_string_length_bounds) {
  LB_CHECK(ic(pg(LogicalKind::string, 20), ch(LogicalKind::string, 50)) == Interchange::widening);
  LB_CHECK(ic(pg(LogicalKind::string, 50), ch(LogicalKind::string, 20)) == Interchange::narrowing);
  LB_CHECK(ic(pg(LogicalKind::string, 20), ch(LogicalKind::string, 0)) == Interchange::widening);
  LB_CHECK(ic(pg(LogicalKind::string, 0), ch(LogicalKind::string, 20)) == Interchange::narrowing);
  LB_CHECK(ic(pg(LogicalKind::string, 20), ch(LogicalKind::string, 20)) == Interchange::identical);
}

LB_TEST(recon_uuid_into_text_is_representational) {
  LB_CHECK(ic(pg(LogicalKind::uuid), ch(LogicalKind::string, 0)) == Interchange::representational);
  LB_CHECK(cmp(pg(LogicalKind::uuid), ch(LogicalKind::string, 0)) == Comparability::normalized);
  // varchar(10) cannot hold 36 characters.
  LB_CHECK(ic(pg(LogicalKind::uuid), ch(LogicalKind::string, 10)) == Interchange::narrowing);
}

LB_TEST(recon_binary_into_text_is_not_comparable) {
  // Hex on one side, raw bytes on the other: the values may survive, and there
  // is no rendering both sides can be held to.
  LB_CHECK(cmp(pg(LogicalKind::binary), ch(LogicalKind::string, 0)) ==
           Comparability::not_comparable);
}

LB_TEST(recon_boolean_into_text_is_not_comparable) {
  // 't', 'true', '1', 'TRUE' — and nothing in the schema says which.
  LB_CHECK(cmp(pg(LogicalKind::boolean), ch(LogicalKind::string, 0)) ==
           Comparability::not_comparable);
}

// --- temporal ---------------------------------------------------------------

LB_TEST(recon_wall_clock_and_instant_never_compare) {
  // The design's sharpest edge: a timestamp and a timestamptz differ by a zone
  // nobody wrote down, so neither direction is comparable however the values
  // happen to line up today.
  LB_CHECK(ic(pg(LogicalKind::timestamptz), ch(LogicalKind::timestamp)) == Interchange::narrowing);
  LB_CHECK(cmp(pg(LogicalKind::timestamptz), ch(LogicalKind::timestamp)) ==
           Comparability::not_comparable);
  LB_CHECK(ic(pg(LogicalKind::timestamp), ch(LogicalKind::timestamptz)) ==
           Interchange::representational);
  LB_CHECK(cmp(pg(LogicalKind::timestamp), ch(LogicalKind::timestamptz)) ==
           Comparability::not_comparable);
}

LB_TEST(recon_fractional_second_precision_is_a_bound) {
  LB_CHECK(ic(my(LogicalKind::timestamp, 3), pg(LogicalKind::timestamp, 6)) ==
           Interchange::widening);
  LB_CHECK(ic(my(LogicalKind::timestamp, 6), pg(LogicalKind::timestamp, 3)) ==
           Interchange::narrowing);
  LB_CHECK(ic(my(LogicalKind::timestamp, 3), pg(LogicalKind::timestamp, 3)) ==
           Interchange::identical);
}

LB_TEST(recon_date_into_timestamp_widens_and_into_an_instant_does_not_compare) {
  LB_CHECK(ic(pg(LogicalKind::date), ch(LogicalKind::timestamp)) == Interchange::widening);
  LB_CHECK(cmp(pg(LogicalKind::date), ch(LogicalKind::timestamp)) == Comparability::normalized);
  LB_CHECK(cmp(pg(LogicalKind::date), ch(LogicalKind::timestamptz)) ==
           Comparability::not_comparable);
  LB_CHECK(ic(pg(LogicalKind::timestamp), ch(LogicalKind::date)) == Interchange::narrowing);
}

LB_TEST(recon_mysql_time_is_a_duration_not_a_time_of_day) {
  // MySQL TIME spans -838:59:59 to 838:59:59, so the decoder maps it to interval
  // and Postgres `time` is the wrong destination — not merely a lossy one.
  LB_CHECK(ic(my(LogicalKind::interval), pg(LogicalKind::time)) == Interchange::representational);
  LB_CHECK(cmp(my(LogicalKind::interval), pg(LogicalKind::time)) == Comparability::not_comparable);
}

LB_TEST(recon_interval_compares_only_within_one_family) {
  LB_CHECK(cmp(pg(LogicalKind::interval, 0, 0, "interval"),
               pg(LogicalKind::interval, 0, 0, "interval")) == Comparability::exact);
  LB_CHECK(cmp(pg(LogicalKind::interval), my(LogicalKind::interval)) ==
           Comparability::not_comparable);
}

// --- json and user-defined types --------------------------------------------

LB_TEST(recon_json_is_not_comparable_but_jsonb_is) {
  // jsonb stores a canonical form — keys sorted, whitespace normalised — so two
  // jsonb columns really do compare. Plain json preserves the input text and
  // does not.
  LB_CHECK(cmp(pg(LogicalKind::json, 0, 0, "json"), pg(LogicalKind::json, 0, 0, "json")) ==
           Comparability::not_comparable);
  LB_CHECK(cmp(pg(LogicalKind::json, 0, 0, "jsonb"), pg(LogicalKind::json, 0, 0, "jsonb")) ==
           Comparability::exact);
  // Across engines, even two jsonb spellings cannot be trusted.
  LB_CHECK(cmp(pg(LogicalKind::json, 0, 0, "jsonb"), ch(LogicalKind::json, 0, 0, "jsonb")) ==
           Comparability::not_comparable);
}

LB_TEST(recon_user_defined_types_compare_only_against_themselves) {
  LB_CHECK(cmp(pg(LogicalKind::source_native, 0, 0, "citext"),
               pg(LogicalKind::source_native, 0, 0, "citext")) == Comparability::normalized);
  LB_CHECK(ic(pg(LogicalKind::source_native, 0, 0, "citext"),
              pg(LogicalKind::source_native, 0, 0, "ltree")) == Interchange::incompatible);
  LB_CHECK(cmp(pg(LogicalKind::source_native, 0, 0, "citext"), ch(LogicalKind::string, 0)) ==
           Comparability::not_comparable);
}

// --- the residue ------------------------------------------------------------

LB_TEST(recon_nonsense_pairs_are_incompatible) {
  LB_CHECK(ic(pg(LogicalKind::boolean), ch(LogicalKind::date)) == Interchange::incompatible);
  LB_CHECK(ic(pg(LogicalKind::uuid), ch(LogicalKind::int64)) == Interchange::incompatible);
  LB_CHECK(ic(pg(LogicalKind::binary), ch(LogicalKind::timestamp)) == Interchange::incompatible);
}

LB_TEST(recon_float_pairs_never_fall_through_to_incompatible) {
  // float32 -> float64 is a different kind on each side and must not reach the
  // default branch, which is what happens if only the int/decimal crossings are
  // enumerated.
  LB_CHECK(ic(pg(LogicalKind::float32), ch(LogicalKind::float64)) == Interchange::widening);
  LB_CHECK(ic(pg(LogicalKind::float64), ch(LogicalKind::float32)) == Interchange::narrowing);
}

LB_TEST(recon_is_lossy_matches_the_documented_severity_order) {
  LB_CHECK(!lb::recon::is_lossy(Interchange::identical));
  LB_CHECK(!lb::recon::is_lossy(Interchange::widening));
  LB_CHECK(!lb::recon::is_lossy(Interchange::representational));
  LB_CHECK(lb::recon::is_lossy(Interchange::approximating));
  LB_CHECK(lb::recon::is_lossy(Interchange::narrowing));
  LB_CHECK(lb::recon::is_lossy(Interchange::incompatible));
}

// --- the endpoint an Iceberg sink resolves to --------------------------------

LB_TEST(recon_resolves_an_iceberg_sink_rather_than_claiming_none_is_configured) {
  // Before the Iceberg sink was taught to `from_sink`, a pipeline writing to it
  // got "no sink is configured to reconcile against" — factually wrong, and it
  // sends the reader to look at their config rather than at the gap.
  lb::Config cfg;
  lb::SinkIceberg i;
  i.bucket = "lakehouse";
  i.prefix = "warehouse";
  i.namespace_ = "cdc";
  i.table = "orders";
  i.endpoint = "http://127.0.0.1:9000";
  i.access_key_id = "K";
  i.secret_access_key = "S";
  cfg.sink_iceberg = i;

  auto spec = lb::recon::EndpointSpec::from_sink(cfg);
  LB_CHECK(spec.has_value());
  LB_CHECK(spec->kind == lb::recon::EndpointKind::iceberg);
  // The path comes from the config's own accessor, so the endpoint and the sink
  // cannot drift about where the table lives.
  LB_CHECK(spec->path == "s3://lakehouse/warehouse/cdc/orders");
  LB_CHECK(spec->access_key_id == "K");
  // A custom endpoint is usually a bare host, where a bucket-prefixed hostname
  // does not resolve — `addressing = auto` has to mean path-style there.
  LB_CHECK(spec->path_style);
}

LB_TEST(recon_iceberg_addressing_follows_the_sink_setting) {
  lb::Config cfg;
  lb::SinkIceberg i;
  i.bucket = "b";
  i.table = "t";
  i.addressing = "virtual";
  cfg.sink_iceberg = i;
  auto spec = lb::recon::EndpointSpec::from_sink(cfg);
  LB_CHECK(spec.has_value());
  LB_CHECK(!spec->path_style);
}

LB_TEST(recon_names_a_sink_it_cannot_read_instead_of_denying_one_exists) {
  // The defect this replaces: `from_sink` was a chain of `if (cfg.sink_X)` and a
  // trailing "no sink is configured to reconcile against". Add a sink to Config
  // and forget that chain, and a pipeline with a perfectly good sink is told it
  // has none — which sends the reader to their config file instead of to the gap.
  lb::Config cfg;
  cfg.sink_s3 = lb::SinkS3{};
  auto spec = lb::recon::EndpointSpec::from_sink(cfg);
  LB_CHECK(!spec.has_value());
  LB_CHECK(spec.error().message.find("'s3'") != std::string::npos);
  LB_CHECK(spec.error().message.find("no sink is configured") == std::string::npos);
}

LB_TEST(recon_still_says_none_when_there_genuinely_is_none) {
  lb::Config cfg;
  auto spec = lb::recon::EndpointSpec::from_sink(cfg);
  LB_CHECK(!spec.has_value());
  LB_CHECK(spec.error().message.find("no sink is configured") != std::string::npos);
}

LB_TEST(config_sink_table_covers_every_sink_the_struct_can_hold) {
  // One enumeration, shared by `validate()`'s "exactly one sink" count and by
  // recon. A sink present in the struct and absent from the list makes the count
  // read zero, so `validate()` refuses to start — loud, on the next run, instead
  // of a second caller quietly not knowing the sink exists.
  lb::Config cfg;
  const auto names = cfg.sink_table();
  LB_CHECK(names.size() == 7);
  for (const auto& [name, present] : names) {
    LB_CHECK(!name.empty());
    LB_CHECK(!present);  // nothing configured on a default Config
  }
  LB_CHECK(cfg.configured_sink().empty());

  // Each one, in turn, must be the one reported.
  lb::Config a; a.sink_iceberg = lb::SinkIceberg{};
  LB_CHECK(a.configured_sink() == "iceberg");
  lb::Config b; b.sink_clickhouse = lb::SinkClickHouse{};
  LB_CHECK(b.configured_sink() == "clickhouse");
  lb::Config c; c.sink_postgres = lb::SinkPostgres{};
  LB_CHECK(c.configured_sink() == "postgres");
}
