#include "lb/recon/run.hpp"

#include <cstdio>
#include <memory>
#include <utility>

#include "lb/recon/endpoint.hpp"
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

  const SchemaDiff diff = diff_schemas(std::move(*ls), std::move(*rs), dopts);
  const std::string out = opts.json
                              ? render_diff_json(diff, (*left_ep)->describe(),
                                                 (*right_ep)->describe())
                              : render_diff(diff, (*left_ep)->describe(), (*right_ep)->describe());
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
