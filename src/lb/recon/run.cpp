#include "lb/recon/run.hpp"

#include <chrono>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <map>
#include <memory>
#include <thread>
#include <utility>

#include "lb/recon/compare.hpp"
#include "lb/recon/diff_writer.hpp"
#include "lb/recon/metrics.hpp"
#include "lb/recon/endpoint.hpp"
#include "lb/recon/lag.hpp"
#include "lb/recon/scan.hpp"
#include "lb/recon/report.hpp"
#include "lb/recon/schema_diff.hpp"

namespace lb::recon {
namespace {

EndpointSpec spec_from_config(const ReconEndpointConfig& c) {
  EndpointSpec s;
  s.kind = endpoint_kind_from_string(c.kind).value_or(EndpointKind::postgres);
  s.dsn = c.dsn;
  s.host = c.host;
  s.port = c.port;
  s.user = c.user;
  s.password = c.password;
  s.database = c.database;
  s.url = c.url;
  s.path = c.path;
  s.tls = c.tls;
  s.tls_ca_file = c.tls_ca_file;
  s.default_ns = c.schema.empty() ? c.database : c.schema;
  return s;
}

// Resolution order, most explicit first: a URI on the command line, then
// `[recon.left]`/`[recon.right]`, then the configured pipeline. The last of
// those is why an existing deployment reconciles with no new configuration.
struct Resolved {
  EndpointSpec spec;
  QualifiedName relation;  // from a URI fragment; empty otherwise
};

std::expected<Resolved, Error> resolve(const Config& cfg, Side side, const std::string& uri) {
  if (!uri.empty()) {
    auto parsed = EndpointSpec::parse_uri(uri);
    if (!parsed) return std::unexpected(parsed.error());
    return Resolved{std::move(parsed->first), std::move(parsed->second)};
  }
  const auto& declared = side == Side::left ? cfg.recon.left : cfg.recon.right;
  if (declared) return Resolved{spec_from_config(*declared), {}};
  auto spec = side == Side::left ? EndpointSpec::from_source(cfg) : EndpointSpec::from_sink(cfg);
  if (!spec) return std::unexpected(spec.error());
  return Resolved{std::move(*spec), {}};
}

void report_error(const Error& e) {
  std::fprintf(stderr, "[%s] %s\n", std::string(to_string(e.cls)).c_str(), e.message.c_str());
}

}  // namespace

int run_inspect(const Config& cfg, const Options& opts) {
  auto resolved = resolve(cfg, opts.side, opts.side == Side::left ? opts.left_uri : opts.right_uri);
  if (!resolved) {
    report_error(resolved.error());
    return exit_code(resolved.error().cls);
  }
  auto endpoint = make_endpoint(resolved->spec);
  if (!endpoint) {
    report_error(endpoint.error());
    return exit_code(endpoint.error().cls);
  }

  if (opts.list || opts.table.empty()) {
    auto rels = (*endpoint)->list_relations();
    if (!rels) {
      report_error(rels.error());
      return exit_code(rels.error().cls);
    }
    if (opts.json) {
      std::printf("{\n  \"endpoint\": \"%s\",\n  \"relations\": [\n",
                  (*endpoint)->describe().c_str());
      for (std::size_t i = 0; i < rels->size(); ++i) {
        std::printf("    \"%s\"%s\n", (*rels)[i].to_string().c_str(),
                    i + 1 < rels->size() ? "," : "");
      }
      std::printf("  ]\n}\n");
    } else {
      std::printf("%s\n\n", (*endpoint)->describe().c_str());
      for (const auto& r : *rels) std::printf("  %s\n", r.to_string().c_str());
      std::printf("\n%zu relation(s)\n", rels->size());
    }
    return 0;
  }

  const QualifiedName name =
      resolved->relation.empty() ? QualifiedName::parse(opts.table) : resolved->relation;
  auto schema = (*endpoint)->describe_relation(name);
  if (!schema) {
    report_error(schema.error());
    return exit_code(schema.error().cls);
  }
  const std::string out = opts.json ? render_schema_json(*schema, (*endpoint)->describe())
                                    : render_schema(*schema, (*endpoint)->describe());
  std::fputs(out.c_str(), stdout);
  return 0;
}

namespace {

// Everything a comparison needs, resolved once: both endpoints, both schemas,
// the schema verdict, and the two scan plans.
struct Prepared {
  std::unique_ptr<IEndpoint> left;
  std::unique_ptr<IEndpoint> right;
  SchemaDiff diff;
  ScanPlan left_plan;
  ScanPlan right_plan;
  std::vector<std::string> compared_columns;  // shared order, for the explain pass
};

std::expected<Prepared, Error> prepare(const Config& cfg, const Options& opts, Mode mode) {
  auto left_r = resolve(cfg, Side::left, opts.left_uri);
  if (!left_r) return std::unexpected(left_r.error());
  auto right_r = resolve(cfg, Side::right, opts.right_uri);
  if (!right_r) return std::unexpected(right_r.error());

  QualifiedName left_name =
      left_r->relation.empty() ? QualifiedName::parse(opts.table) : left_r->relation;
  QualifiedName right_name = right_r->relation;
  if (right_name.empty() && !opts.right_table.empty()) {
    right_name = QualifiedName::parse(opts.right_table);
  }
  const ReconTableConfig* tc = left_name.empty() ? nullptr : cfg.recon.find(left_name.to_string());
  if (tc != nullptr && right_name.empty() && !tc->right.empty()) {
    right_name = QualifiedName::parse(tc->right);
  }
  if (left_name.empty()) {
    return std::unexpected(Error{ErrorClass::config, "--table schema.name is required"});
  }
  if (right_name.empty()) right_name = left_name;

  Prepared p;
  auto le = make_endpoint(left_r->spec);
  if (!le) return std::unexpected(le.error());
  auto re = make_endpoint(right_r->spec);
  if (!re) return std::unexpected(re.error());
  p.left = std::move(*le);
  p.right = std::move(*re);

  auto ls = p.left->describe_relation(left_name);
  if (!ls) return std::unexpected(ls.error());
  auto rs = p.right->describe_relation(right_name);
  if (!rs) return std::unexpected(rs.error());

  DiffOptions dopts;
  dopts.case_sensitive = cfg.recon.case_sensitive;
  dopts.json_as_text = cfg.recon.json_as_text || opts.json_as_text;
  if (tc != nullptr) {
    dopts.exclude_columns = tc->exclude_columns;
    dopts.key_override = tc->key;
    dopts.have_float_tolerance = !tc->float_tolerance.empty();
  }
  if (opts.float_places > 0) dopts.have_float_tolerance = true;
  // Exactly one side having real types is the CSV-against-a-table case, and the
  // typed side is the one that knows what the values mean.
  bool lt = p.left->capabilities().describes_types;
  bool rt = p.right->capabilities().describes_types;
  // An explicit choice overrides the automatic one, including "neither" — a
  // caller who wants a CSV compared as raw text on both sides can say so.
  if (opts.adopt_schema == "left") { lt = true; rt = false; }
  else if (opts.adopt_schema == "right") { lt = false; rt = true; }
  else if (opts.adopt_schema == "none") { lt = rt = true; }
  else if (!opts.adopt_schema.empty()) {
    return std::unexpected(Error{ErrorClass::config,
                                 "--adopt-schema takes left, right or none, not '" +
                                     opts.adopt_schema + "'"});
  }
  if (lt && !rt) dopts.adopted_from_left = adopt_types(*ls, *rs, dopts.case_sensitive);
  if (rt && !lt) dopts.adopted_from_right = adopt_types(*rs, *ls, dopts.case_sensitive);
  // A file has no key concept at all, so it takes the other side's rather than
  // blocking. A *table* missing a key still blocks: that is somebody having
  // dropped one, which is worth stopping for.
  if (!p.left->capabilities().declares_keys) adopt_key(*rs, *ls, dopts.case_sensitive);
  if (!p.right->capabilities().declares_keys) adopt_key(*ls, *rs, dopts.case_sensitive);
  p.diff = diff_schemas(std::move(*ls), std::move(*rs), dopts);

  CanonicalOptions canon;
  canon.json_as_text = cfg.recon.json_as_text || opts.json_as_text;
  canon.trim_char_padding = !opts.keep_char_padding;
  if (tc != nullptr && !tc->float_tolerance.empty()) {
    // "1e-9" -> nine decimal places. A digest cannot carry a tolerance, so the
    // knob buys a rounding; §17.4 says so rather than letting the name imply
    // something the mechanism cannot do.
    const double tol = std::strtod(tc->float_tolerance.c_str(), nullptr);
    int places = 0;
    for (double v = tol; v > 0 && v < 1 && places < 30; v *= 10) ++places;
    canon.float_places = places > 0 ? places : 9;
  }
  // An explicit --float-digits wins over the tolerance-derived value: the
  // caller has said what precision they mean.
  if (opts.float_places > 0) canon.float_places = opts.float_places;

  p.left_plan.relation = p.diff.left.name;
  p.right_plan.relation = p.diff.right.name;
  p.left_plan.canonical = canon;
  p.right_plan.canonical = canon;
  p.left_plan.page = opts.page;
  p.right_plan.page = opts.page;
  p.left_plan.need_row_digest = mode == Mode::rows;
  p.right_plan.need_row_digest = mode == Mode::rows;
  p.left_plan.keyless = opts.keyless;
  p.right_plan.keyless = opts.keyless;
  p.left_plan.spill_dir = opts.spill_dir;
  p.right_plan.spill_dir = opts.spill_dir;
  p.left_plan.spill_budget = opts.spill_budget;
  p.right_plan.spill_budget = opts.spill_budget;
  const std::string where = !opts.where.empty() ? opts.where : (tc != nullptr ? tc->where : "");
  p.left_plan.where = where;
  p.right_plan.where = where;

  // Shard bounds. Both sides get the SAME bounds — a range applied to one side
  // only would report every row in the gap as missing, which looks exactly like
  // real drift.
  const auto split = [](const std::string& s) {
    std::vector<std::string> out;
    std::size_t at = 0;
    while (at <= s.size()) {
      const auto comma = s.find(',', at);
      out.push_back(s.substr(at, comma == std::string::npos ? std::string::npos : comma - at));
      if (comma == std::string::npos) break;
      at = comma + 1;
    }
    return out;
  };
  if (!opts.resume_from.empty()) {
    p.left_plan.after_key = split(opts.resume_from);
    p.right_plan.after_key = p.left_plan.after_key;
  }
  if (!opts.key_range.empty()) {
    const auto colon = opts.key_range.find(':');
    if (colon == std::string::npos) {
      return std::unexpected(Error{ErrorClass::config,
                                   "--key-range takes lo:hi (either side may be empty)"});
    }
    const std::string lo = opts.key_range.substr(0, colon);
    const std::string hi = opts.key_range.substr(colon + 1);
    if (!lo.empty()) {
      p.left_plan.after_key = split(lo);
      p.right_plan.after_key = p.left_plan.after_key;
    }
    if (!hi.empty()) {
      p.left_plan.until_key = split(hi);
      p.right_plan.until_key = p.left_plan.until_key;
    }
  }

  if (opts.keyless) {
    // Every comparable column becomes payload, and the digest becomes the key.
    // Nothing else in the pipeline needs to know: the merge join sees one string
    // key and behaves exactly as it always does.
    p.left_plan.key_columns = {keyless_key_column()};
    p.right_plan.key_columns = {keyless_key_column()};
    p.left_plan.need_row_digest = true;
    p.right_plan.need_row_digest = true;
    for (const auto& c : p.diff.columns) {
      if (!c.compared || !c.left || !c.right) continue;
      p.left_plan.value_columns.push_back(*c.left);
      p.right_plan.value_columns.push_back(*c.right);
      p.compared_columns.push_back(c.name);
    }
    if (p.compared_columns.empty()) {
      return std::unexpected(Error{ErrorClass::recon_incomparable,
                                   "a keyless comparison needs at least one comparable column"});
    }
    return p;
  }

  // Key columns, resolved on each side but in ONE order — the join's order. A
  // composite key taken in different orders on the two sides joins nothing.
  for (const auto& name : p.diff.key_columns) {
    const ColumnInfo* lc = p.diff.left.find(name, cfg.recon.case_sensitive);
    const ColumnInfo* rc = p.diff.right.find(name, cfg.recon.case_sensitive);
    if (lc == nullptr || rc == nullptr) {
      return std::unexpected(Error{ErrorClass::recon_incomparable,
                                   "key column '" + name + "' is missing on one side"});
    }
    if (auto why = key_column_usable(*lc); !why.empty()) {
      return std::unexpected(Error{ErrorClass::recon_incomparable, why});
    }
    p.left_plan.key_columns.push_back(*lc);
    p.right_plan.key_columns.push_back(*rc);
  }

  if (mode == Mode::rows) {
    for (const auto& c : p.diff.columns) {
      if (!c.compared || c.is_key || !c.left || !c.right) continue;
      p.left_plan.value_columns.push_back(*c.left);
      p.right_plan.value_columns.push_back(*c.right);
      p.compared_columns.push_back(c.name);
    }
  }
  return p;
}

// Re-reads a bounded set of keys on both sides and reports which of the reported
// differences are still there.
//
// This is the lag-versus-drift separation (§17.7) in the form the current
// plumbing supports: a second look, not a watermark wait. A destination that was
// merely behind will have caught up; one that is wrong will not. It costs a point
// lookup per key rather than a second scan, which is what makes it affordable.
struct Recheck {
  std::size_t rechecked = 0;
  std::size_t still_differing = 0;
};

std::expected<Recheck, Error> recheck_keys(Prepared& p, const std::vector<KeyTuple>& keys) {
  Recheck out;
  if (keys.empty()) return out;
  auto lrows = p.left->fetch(p.left_plan, keys);
  if (!lrows) return std::unexpected(lrows.error());
  auto rrows = p.right->fetch(p.right_plan, keys);
  if (!rrows) return std::unexpected(rrows.error());

  const std::size_t nk = p.left_plan.key_columns.size();
  const auto index = [nk](const std::vector<std::vector<std::optional<std::string>>>& rows) {
    std::map<std::string, std::vector<std::optional<std::string>>> by_key;
    for (const auto& r : rows) {
      std::string k;
      for (std::size_t i = 0; i < nk && i < r.size(); ++i) k += r[i].value_or("\x01") + "\x02";
      by_key[k] = r;
    }
    return by_key;
  };
  const auto li = index(*lrows);
  const auto ri = index(*rrows);

  for (const auto& key : keys) {
    std::string k;
    for (const auto& v : key) k += v + "\x02";
    ++out.rechecked;
    const auto l = li.find(k);
    const auto r = ri.find(k);
    if (l == li.end() || r == ri.end()) {
      if (l != r) ++out.still_differing;  // present on exactly one side
      continue;
    }
    if (l->second != r->second) ++out.still_differing;
  }
  return out;
}

}  // namespace

int run_data_compare(const Config& cfg, const Options& opts, Mode mode) {
  auto prepared = prepare(cfg, opts, mode);
  if (!prepared) {
    report_error(prepared.error());
    return exit_code(prepared.error().cls);
  }
  auto& p = *prepared;

  // A keyless comparison joins on content, so "the two sides declare different
  // keys" and "neither declares one" are not obstacles to it — they are the
  // reason someone reached for it.
  if (p.diff.blocked() && !opts.force && !opts.keyless) {
    std::fputs(render_diff(p.diff, p.left->describe(), p.right->describe(), opts.show_all_columns).c_str(), stdout);
    std::fprintf(stderr,
                 "\nrefusing to compare data: the schema comparison is blocked. Fix the "
                 "findings above, or pass --force.\n");
    return exit_code(ErrorClass::recon_incomparable);
  }
  if (mode == Mode::rows && p.compared_columns.empty()) {
    std::fputs(render_diff(p.diff, p.left->describe(), p.right->describe(), opts.show_all_columns).c_str(), stdout);
    std::fprintf(stderr,
                 "\nno payload column can be compared; `recon keys` would still work.\n");
    return exit_code(ErrorClass::recon_incomparable);
  }

  // --------------------------------------------- comparing against a live pipeline
  //
  // Both policies read the DESTINATION's watermark, so both need a pipeline rather
  // than two bare URIs. Refusing by name beats doing nothing quietly: a flag that
  // appears to be in force and is not is worse than one that is rejected.
  const bool live = has_pipeline(cfg, opts.left_uri, opts.right_uri);
  if ((opts.at_rest || opts.on_lag_recheck) && !live) {
    std::fprintf(stderr,
                 "%s reads the destination's watermark, which needs a configured "
                 "pipeline — two bare --left/--right URIs have no sink to ask.\n",
                 opts.at_rest ? "--at-rest" : "--on-lag recheck");
    return exit_code(ErrorClass::config);
  }

  // The source position observed BEFORE the scan. Everything that existed at the
  // source when we looked is covered once the watermark reaches this, and nothing
  // weaker licenses the conclusion "what still differs is drift".
  std::uint64_t scan_start_position = 0;
  if (live && (opts.at_rest || opts.on_lag_recheck)) {
    auto point = read_pipeline_point(cfg);
    if (!point) {
      report_error(point.error());
      return exit_code(point.error().cls);
    }
    scan_start_position = point->source_end;
    if (opts.at_rest) {
      auto waited = wait_for_watermark(cfg, scan_start_position, opts.lag_timeout);
      if (!waited) {
        report_error(waited.error());
        return exit_code(waited.error().cls);
      }
      if (!waited->caught_up) {
        // 22, not 21: nothing was compared, so this is "could not tell you"
        // rather than "found differences". Collapsing the two is the distinction
        // DESIGN §17.9 exists to protect — a monitoring script that cannot
        // separate them will treat this as drift exactly once.
        std::fprintf(
            stderr,
            "--at-rest: the destination has not caught up after %ds.\n"
            "  source end     %s\n"
            "  sink watermark %s\n"
            "Nothing was compared.\n"
            "\n"
            "This waits for the watermark to reach the END OF THE SOURCE'S LOG, so it "
            "needs a pipeline that is actually running — a stopped one never arrives, "
            "however long the timeout. On an idle publication it also needs the "
            "heartbeat (§6.3): without it the watermark does not advance past WAL that "
            "carries nothing of ours, and this waits forever for a pipeline with "
            "nothing to do.\n"
            "Otherwise: --lag-timeout N to wait longer, or --on-lag recheck to compare "
            "anyway and have the differences classified.\n",
            waited->waited_seconds, waited->last.source_end_text.c_str(),
            waited->last.sink_watermark_text.c_str());
        return exit_code(ErrorClass::recon_incomparable);
      }
      // Re-read: waiting moved time forward, and what matters for the scan about to
      // start is the position it is about to see.
      auto now = read_pipeline_point(cfg);
      if (now) scan_start_position = now->source_end;
    }
  }

  if (opts.print_sql) {
    auto ls = build_scan_sql(p.diff.left.engine, p.left_plan, {}, opts.page);
    auto rs = build_scan_sql(p.diff.right.engine, p.right_plan, {}, opts.page);
    if (!ls) {
      report_error(ls.error());
      return exit_code(ls.error().cls);
    }
    if (!rs) {
      report_error(rs.error());
      return exit_code(rs.error().cls);
    }
    std::printf("-- left (%s)\n%s\n-- right (%s)\n%s\n",
                std::string(to_string(p.diff.left.engine)).c_str(), ls->c_str(),
                std::string(to_string(p.diff.right.engine)).c_str(), rs->c_str());
    return 0;
  }

  // One snapshot per side for the length of the scan. A keyset scan is many round
  // trips, so without this a row that moves across a page boundary between two of
  // them is read twice or not at all — and the report calls that a difference.
  // Released explicitly below, BEFORE any recheck: a recheck inside the same
  // snapshot re-reads the same bytes and can only ever say "still differing".
  if (opts.consistent_scan) {
    if (auto r = p.left->begin_consistent_scan(); !r) {
      report_error(r.error());
      return exit_code(r.error().cls);
    }
    if (auto r = p.right->begin_consistent_scan(); !r) {
      p.left->end_consistent_scan();
      report_error(r.error());
      return exit_code(r.error().cls);
    }
  }
  const auto release_snapshots = [&] {
    p.left->end_consistent_scan();
    p.right->end_consistent_scan();
  };

  auto lc = p.left->scan(p.left_plan);
  if (!lc) {
    release_snapshots();
    report_error(lc.error());
    return exit_code(lc.error().cls);
  }
  auto rc = p.right->scan(p.right_plan);
  if (!rc) {
    release_snapshots();
    report_error(rc.error());
    return exit_code(rc.error().cls);
  }

  // The complete diff, streamed as the join finds it. Bounded memory: the only
  // thing held is one batch of keys awaiting a value fetch.
  std::unique_ptr<DiffWriter> writer;
  std::vector<KeyTuple> pending;
  std::uint64_t explained_rows = 0;
  if (!opts.out_path.empty()) {
    const auto fmt = diff_format_from_string(opts.out_format);
    if (!fmt) {
      std::fprintf(stderr, "unknown --out-format '%s' (csv, ndjson)\n", opts.out_format.c_str());
      release_snapshots();
      return exit_code(ErrorClass::config);
    }
    std::vector<std::string> key_names;
    for (const auto& c : p.left_plan.key_columns) key_names.push_back(c.name);
    auto w = DiffWriter::create(opts.out_path, *fmt, std::move(key_names));
    if (!w) {
      release_snapshots();
      report_error(w.error());
      return exit_code(w.error().cls);
    }
    writer = std::move(*w);
  }

  // Fetches both sides for a batch of differing keys and writes one row per
  // column that actually differs. Batched so every differing row is covered —
  // `--max-diffs` bounds what is printed, never what is written.
  const auto flush_values = [&]() -> std::expected<void, Error> {
    if (pending.empty()) return {};
    auto lrows = p.left->fetch(p.left_plan, pending);
    if (!lrows) return std::unexpected(lrows.error());
    auto rrows = p.right->fetch(p.right_plan, pending);
    if (!rrows) return std::unexpected(rrows.error());
    const auto rows =
        explain_rows(p.left_plan, p.compared_columns, pending, *lrows, *rrows);
    for (const auto& row : rows) {
      for (const auto& cell : row.cells) {
        if (auto r = writer->value_difference(row.key, cell.column, cell.left, cell.right); !r) {
          return std::unexpected(r.error());
        }
      }
      ++explained_rows;
    }
    pending.clear();
    return {};
  };

  DiffSink sink = [&](std::string_view change, const KeyTuple& key) -> std::expected<void, Error> {
    if (change != "differs") return writer->membership(change, key);
    if (!opts.explain) return writer->differs_unexplained(key);
    pending.push_back(key);
    if (pending.size() >= opts.explain_batch) return flush_values();
    return {};
  };

  auto stats = merge_compare(**lc, **rc, p.left_plan.key_columns, opts.max_diffs, opts.keyless,
                             writer ? &sink : nullptr);
  if (!stats) {
    release_snapshots();
    report_error(stats.error());
    return exit_code(stats.error().cls);
  }
  if (writer) {
    if (auto r = flush_values(); !r) {
      release_snapshots();
      report_error(r.error());
      return exit_code(r.error().cls);
    }
    if (auto r = writer->finish(); !r) {
      release_snapshots();
      report_error(r.error());
      return exit_code(r.error().cls);
    }
    std::fprintf(stderr, "wrote %llu row(s) to %s\n",
                 static_cast<unsigned long long>(writer->rows_written()), opts.out_path.c_str());
  }

  // Second pass: full canonical values for the keys that differ, so the report
  // names the column rather than only the row.
  std::vector<ExplainedRow> explained;
  if (opts.explain && opts.keyless) {
    // There is no key to look a row back up by. Saying so beats printing nothing
    // and letting the flag look ineffective.
    std::fprintf(stderr,
                 "note: --explain has nothing to name in a keyless comparison; the rows "
                 "that differ have no identity to re-read them by\n");
  } else if (opts.explain && !stats->sample_differing.empty()) {
    auto lrows = p.left->fetch(p.left_plan, stats->sample_differing);
    auto rrows = p.right->fetch(p.right_plan, stats->sample_differing);
    if (lrows && rrows) {
      explained = explain_rows(p.left_plan, p.compared_columns, stats->sample_differing, *lrows,
                               *rrows);
    } else {
      std::fprintf(stderr, "note: --explain could not re-read the differing rows\n");
    }
  }

  // Everything above belongs to the scan's snapshot — including --explain, which
  // must name the values the comparison actually saw rather than whatever is there
  // by the time it asks. Everything below is a SECOND look and has to see the table
  // as it is now, so the snapshot ends here and not one line later.
  release_snapshots();

  RecheckResult recheck;
  bool watermark_confirmed = false;
  const bool second_look = opts.recheck_after >= 0 || opts.on_lag_recheck;
  if (second_look && stats->differences() > 0) {
    if (opts.on_lag_recheck) {
      // The watermark wait DESIGN §17.7 describes, rather than `--recheck`'s guessed
      // sleep. Sleep too little and lag reads as drift; too long and it is dead time.
      // The condition is exact, so neither happens.
      std::fprintf(stderr, "waiting for the destination to reach the source position "
                           "observed at scan start (up to %ds)…\n", opts.lag_timeout);
      auto waited = wait_for_watermark(cfg, scan_start_position, opts.lag_timeout);
      if (!waited) {
        report_error(waited.error());
        return exit_code(waited.error().cls);
      }
      watermark_confirmed = waited->caught_up;
      if (waited->caught_up) {
        std::fprintf(stderr, "  caught up after %ds; anything still differing is drift\n",
                     waited->waited_seconds);
      } else {
        // Said out loud. Without it the recheck below would read as a drift verdict
        // when it is really "the destination never caught up, so I cannot tell you".
        std::fprintf(stderr,
                     "  NOT caught up after %ds (watermark %s, source end %s). What "
                     "follows cannot separate lag from drift.\n",
                     waited->waited_seconds, waited->last.sink_watermark_text.c_str(),
                     waited->last.source_end_text.c_str());
      }
    } else if (opts.recheck_after > 0) {
      std::fprintf(stderr, "waiting %ds before the second look…\n", opts.recheck_after);
      std::this_thread::sleep_for(std::chrono::seconds(opts.recheck_after));
    }
    std::vector<KeyTuple> keys = stats->sample_differing;
    keys.insert(keys.end(), stats->sample_only_left.begin(), stats->sample_only_left.end());
    keys.insert(keys.end(), stats->sample_only_right.begin(), stats->sample_only_right.end());
    if (keys.size() > opts.max_diffs) keys.resize(opts.max_diffs);
    if (auto r = recheck_keys(p, keys); r) {
      recheck = RecheckOutcome{.rechecked = r->rechecked,
                               .still_differing = r->still_differing,
                               .watermark_confirmed = watermark_confirmed};
    }
  }

  if (opts.emit_repair_sql) {
    if (opts.keyless) {
      std::fprintf(stderr,
                   "--emit-repair-sql needs a key: a multiset comparison can say a row is "
                   "different but not which row to address\n");
      return exit_code(ErrorClass::recon_incomparable);
    }
    std::fputs(render_repair_sql(p.diff, stats->sample_only_left, stats->sample_only_right,
                                 explained, p.compared_columns, stats->only_left,
                                 stats->only_right, stats->matched_differing)
                   .c_str(),
               stdout);
    return stats->identical() ? 0 : exit_code(ErrorClass::recon_mismatch);
  }

  const bool rows_mode = mode == Mode::rows;
  const std::string out =
      opts.json ? render_compare_json(*stats, p.diff, p.left->describe(), p.right->describe(),
                                      rows_mode, p.compared_columns, explained, recheck)
                : render_compare(*stats, p.diff, p.left->describe(), p.right->describe(),
                                 rows_mode, p.compared_columns, explained, recheck);
  std::fputs(out.c_str(), stdout);

  return stats->identical() ? 0 : exit_code(ErrorClass::recon_mismatch);
}

int run_metrics(const Config& cfg, const Options& opts) {
  // Metrics need the schemas only to know which columns to aggregate, so a
  // blocked schema comparison is survivable here in a way it is not for a row
  // comparison — there is no join to plan.
  auto prepared = prepare(cfg, opts, Mode::rows);
  if (!prepared) {
    report_error(prepared.error());
    return exit_code(prepared.error().cls);
  }
  auto& p = *prepared;

  std::vector<MetricSpec> specs;
  auto built = builtin_metrics(p.diff.left.engine, p.diff.left, p.diff.right.engine, p.diff.right,
                               p.compared_columns, p.left_plan.canonical, p.left_plan.where);
  if (!built) {
    report_error(built.error());
    return exit_code(built.error().cls);
  }
  specs = std::move(*built);

  const bool custom_ok =
      p.left->capabilities().arbitrary_sql && p.right->capabilities().arbitrary_sql;
  for (const auto& m : cfg.recon.metrics) {
    if (m.left.empty() || m.right.empty()) {
      std::fprintf(stderr, "metric '%s': both `left` and `right` SQL are required\n",
                   m.name.c_str());
      return exit_code(ErrorClass::config);
    }
    auto tol = Tolerance::parse(m.compare);
    if (!tol) {
      report_error(tol.error());
      return exit_code(tol.error().cls);
    }
    if (!custom_ok) {
      // Reported rather than skipped: a metric that silently did not run is a
      // check the operator believes they have and do not.
      std::fprintf(stderr,
                   "metric '%s': skipped — one endpoint has no SQL engine of its own\n",
                   m.name.c_str());
      continue;
    }
    MetricSpec s;
    s.name = m.name.empty() ? "custom" : m.name;
    s.left_sql = m.left;
    s.right_sql = m.right;
    s.tolerance = *tol;
    s.custom = true;
    specs.push_back(std::move(s));
  }

  std::vector<MetricResult> results;
  for (const auto& s : specs) {
    auto l = p.left->query_rows(s.left_sql);
    auto r = p.right->query_rows(s.right_sql);
    if (!l || !r) {
      MetricResult failed;
      failed.name = s.name;
      failed.ran = false;
      failed.detail = (!l ? l.error() : r.error()).message;
      results.push_back(std::move(failed));
      continue;
    }
    results.push_back(compare_metric(s, *l, *r, opts.max_diffs));
  }

  const std::string out =
      opts.json ? render_metrics_json(results, p.diff, p.left->describe(), p.right->describe())
                : render_metrics(results, p.diff, p.left->describe(), p.right->describe());
  std::fputs(out.c_str(), stdout);

  bool any_failed_to_run = false;
  bool any_disagreed = false;
  for (const auto& r : results) {
    if (!r.ran) any_failed_to_run = true;
    else if (!r.agreed) any_disagreed = true;
  }
  if (any_failed_to_run) return exit_code(ErrorClass::recon_incomparable);
  return any_disagreed ? exit_code(ErrorClass::recon_mismatch) : 0;
}

int run_schema_diff(const Config& cfg, const Options& opts) {
  auto left_r = resolve(cfg, Side::left, opts.left_uri);
  if (!left_r) {
    report_error(left_r.error());
    return exit_code(left_r.error().cls);
  }
  auto right_r = resolve(cfg, Side::right, opts.right_uri);
  if (!right_r) {
    report_error(right_r.error());
    return exit_code(right_r.error().cls);
  }

  // Table names: the URI fragment, then --table/--right-table, then
  // `[[recon.table]]`. A right name that is still empty mirrors the left.
  QualifiedName left_name =
      left_r->relation.empty() ? QualifiedName::parse(opts.table) : left_r->relation;
  QualifiedName right_name = right_r->relation;
  if (right_name.empty() && !opts.right_table.empty()) {
    right_name = QualifiedName::parse(opts.right_table);
  }

  const ReconTableConfig* tc =
      left_name.empty() ? nullptr : cfg.recon.find(left_name.to_string());
  if (tc != nullptr && right_name.empty() && !tc->right.empty()) {
    right_name = QualifiedName::parse(tc->right);
  }
  if (left_name.empty()) {
    std::fprintf(stderr, "recon schema: --table schema.name is required\n");
    return exit_code(ErrorClass::config);
  }
  if (right_name.empty()) right_name = left_name;

  auto left_ep = make_endpoint(left_r->spec);
  if (!left_ep) {
    report_error(left_ep.error());
    return exit_code(left_ep.error().cls);
  }
  auto right_ep = make_endpoint(right_r->spec);
  if (!right_ep) {
    report_error(right_ep.error());
    return exit_code(right_ep.error().cls);
  }

  auto ls = (*left_ep)->describe_relation(left_name);
  if (!ls) {
    report_error(ls.error());
    return exit_code(ls.error().cls);
  }
  auto rs = (*right_ep)->describe_relation(right_name);
  if (!rs) {
    report_error(rs.error());
    return exit_code(rs.error().cls);
  }

  DiffOptions dopts;
  dopts.case_sensitive = cfg.recon.case_sensitive;
  dopts.json_as_text = cfg.recon.json_as_text;
  if (tc != nullptr) {
    dopts.exclude_columns = tc->exclude_columns;
    dopts.key_override = tc->key;
    dopts.have_float_tolerance = !tc->float_tolerance.empty();
  }
  const bool lt = (*left_ep)->capabilities().describes_types;
  const bool rt = (*right_ep)->capabilities().describes_types;
  if (lt && !rt) dopts.adopted_from_left = adopt_types(*ls, *rs, dopts.case_sensitive);
  if (rt && !lt) dopts.adopted_from_right = adopt_types(*rs, *ls, dopts.case_sensitive);
  if (!(*left_ep)->capabilities().declares_keys) adopt_key(*rs, *ls, dopts.case_sensitive);
  if (!(*right_ep)->capabilities().declares_keys) adopt_key(*ls, *rs, dopts.case_sensitive);

  const SchemaDiff diff = diff_schemas(std::move(*ls), std::move(*rs), dopts);
  const std::string out = opts.json
                              ? render_diff_json(diff, (*left_ep)->describe(),
                                                 (*right_ep)->describe())
                              : render_diff(diff, (*left_ep)->describe(), (*right_ep)->describe(), opts.show_all_columns);
  std::fputs(out.c_str(), stdout);

  const int code = exit_code_for(diff);
  // --force downgrades a blocker to a difference. It never downgrades a
  // difference to success: the point of the verb is to report what it found.
  if (opts.force && code == exit_code(ErrorClass::recon_incomparable)) {
    return diff.has_differences() ? exit_code(ErrorClass::recon_mismatch) : 0;
  }
  return code;
}

}  // namespace lb::recon
