#include "lb/iceberg/catalog.hpp"

#include <cstdlib>

#include "lb/format/avro.hpp"
#include "lb/format/json.hpp"

namespace lb::iceberg {
namespace {

constexpr const char* kVersionHint = "metadata/version-hint.text";
// How far past the hint to probe before concluding there is nothing newer. A stale hint is
// normally off by one (a crash between the metadata create and the hint update); a large gap
// would mean many such crashes, and probing forever on a bucket somebody is actively writing
// would never terminate.
constexpr std::int32_t kProbeAhead = 64;

std::string join(std::string_view prefix, std::string_view rest) {
  std::string out(prefix);
  if (!out.empty() && out.back() == '/') out.pop_back();
  return out.empty() ? std::string(rest) : out + "/" + std::string(rest);
}

}  // namespace

std::int32_t parse_version_hint(std::string_view body) {
  // Tolerant on purpose: this is a cache, and the forward probe establishes the truth. Anything
  // unparseable means "start from zero and probe", which is slower but never wrong.
  std::string digits;
  for (const char c : body) {
    if (c >= '0' && c <= '9') {
      digits.push_back(c);
    } else if (!digits.empty()) {
      break;
    }
  }
  if (digits.empty()) return 0;
  const long v = std::strtol(digits.c_str(), nullptr, 10);
  return v > 0 && v < 1000000 ? static_cast<std::int32_t>(v) : 0;
}

// ---------------------------------------------------------------- filesystem -----

std::expected<std::unique_ptr<FilesystemCatalog>, Error> FilesystemCatalog::open(
    sink::S3Client client, std::string prefix) {
  // Probe the CAS before trusting it. A store that ignores `If-None-Match` would let two
  // writers both believe they committed, and that corrupts the table silently and much later —
  // so refusing at startup is the only safe answer.
  const auto probe_key = join(prefix, "metadata/.lb-cas-probe");
  auto supported = client.conditional_put_supported(probe_key);
  if (!supported) return std::unexpected(supported.error());
  if (!*supported) {
    return std::unexpected(Error{
        ErrorClass::config,
        "this object store does not honour If-None-Match on PUT, so a filesystem-style Iceberg "
        "catalog cannot commit atomically on it — two writers would both believe they "
        "succeeded. Use a REST catalog ([sink.iceberg] catalog = \"rest\"), or an endpoint that "
        "supports conditional writes (S3 since 2024, MinIO)."});
  }
  return std::unique_ptr<FilesystemCatalog>(
      new FilesystemCatalog(std::move(client), std::move(prefix)));
}

std::string FilesystemCatalog::table_location() const {
  const auto& cfg = client_.config();
  std::string p = prefix_;
  if (!p.empty() && p.back() == '/') p.pop_back();
  return "s3://" + cfg.bucket + (p.empty() ? "" : "/" + p);
}

std::string FilesystemCatalog::describe() const {
  return "Iceberg filesystem catalog at " + table_location() +
         " (atomic commit via If-None-Match)";
}

std::expected<LoadedTable, Error> FilesystemCatalog::load() {
  LoadedTable out;
  std::int32_t start = 0;
  if (auto hint = client_.get_object(join(prefix_, kVersionHint)); hint && *hint) {
    start = parse_version_hint(**hint);
  } else if (!hint) {
    return std::unexpected(hint.error());
  }

  // Walk forward from the hint. The hint may be stale (a crash after the metadata create and
  // before the hint update), so the newest existing version — not the hint — is the truth.
  std::int32_t found = 0;
  std::string body;
  for (std::int32_t v = start == 0 ? 1 : start; v <= start + kProbeAhead; ++v) {
    const auto key = join(prefix_, "metadata/" + metadata_file_name(v));
    auto obj = client_.get_object(key);
    if (!obj) return std::unexpected(obj.error());
    if (*obj) {
      found = v;
      body = **obj;
      continue;
    }
    // A gap means nothing newer exists — versions are created consecutively by the CAS, so the
    // first absent one ends the sequence.
    if (found != 0 || v > start) break;
  }
  if (found == 0) return out;  // no table yet

  out.version = found;
  out.metadata_location = join(prefix_, "metadata/" + metadata_file_name(found));
  auto parsed = parse_table_metadata(body);
  if (!parsed) return std::unexpected(parsed.error());
  out.metadata = std::move(*parsed);
  return out;
}

std::expected<void, Error> FilesystemCatalog::ensure_table(const TableMetadata& initial) {
  auto existing = load();
  if (!existing) return std::unexpected(existing.error());
  // Idempotent: an existing table is left exactly as it is. A "create" that reset a table's
  // snapshots would destroy history, and `ensure_metadata` runs on every start.
  if (existing->metadata) return {};

  const auto key = join(prefix_, "metadata/" + metadata_file_name(1));
  auto won = client_.put_object_if_absent(key, write_table_metadata(initial));
  if (!won) return std::unexpected(won.error());
  // Losing the race here means another process created the table concurrently, which is the
  // outcome we wanted anyway.
  (void)client_.put_object(join(prefix_, kVersionHint), "1");
  return {};
}

std::expected<CommitOutcome, Error> FilesystemCatalog::commit(const LoadedTable& base,
                                                             const TableMetadata& next) {
  const std::int32_t version = base.version + 1;
  const auto key = join(prefix_, "metadata/" + metadata_file_name(version));
  // THE atomic step. Everything else this sink writes — data files, manifests, manifest lists —
  // is already durable and inert; nothing references it until this one object exists.
  auto won = client_.put_object_if_absent(key, write_table_metadata(next));
  if (!won) return std::unexpected(won.error());
  if (!*won) return CommitOutcome::lost_race;
  // Best effort, and deliberately after the CAS: the hint is a cache, and a crash here leaves
  // it stale, which `load()`'s forward probe handles. Updating it BEFORE the CAS would point
  // readers at a version that might never exist.
  (void)client_.put_object(join(prefix_, kVersionHint), std::to_string(version));
  return CommitOutcome::committed;
}

// ---------------------------------------------------------------------- REST -----

std::expected<std::unique_ptr<RestCatalog>, Error> RestCatalog::open(Config cfg) {
  if (cfg.uri.empty()) {
    return std::unexpected(Error{ErrorClass::config, "the REST catalog needs a uri"});
  }
  if (cfg.namespace_.empty() || cfg.table.empty()) {
    return std::unexpected(
        Error{ErrorClass::config, "the REST catalog needs a namespace and a table name"});
  }
  return std::unique_ptr<RestCatalog>(new RestCatalog(std::move(cfg)));
}

std::expected<net::HttpResponse, Error> RestCatalog::api(const std::string& method,
                                                        const std::string& path,
                                                        const std::string& body) {
  net::HttpRequest req;
  req.method = method;
  req.url = cfg_.uri + path;
  req.body = body;
  req.timeout_seconds = 60;
  req.headers.push_back("Content-Type: application/json");
  if (!cfg_.token.empty()) req.headers.push_back("Authorization: Bearer " + cfg_.token);
  // GET is idempotent and may be retried. A commit POST must not be: a retry after a lost
  // response would assert requirements against a state our own first attempt already changed,
  // and the second attempt would report a lost race we actually won.
  return method == "GET" ? net::send_with_retry(http_, req, {}, ErrorClass::sink_connectivity)
                         : http_.send(req);
}

std::string RestCatalog::table_location() const { return location_; }

std::string RestCatalog::describe() const {
  return "Iceberg REST catalog " + cfg_.uri + " table " + cfg_.namespace_ + "." + cfg_.table;
}

std::expected<LoadedTable, Error> RestCatalog::load() {
  const auto path = "/v1/namespaces/" + cfg_.namespace_ + "/tables/" + cfg_.table;
  auto res = api("GET", path, "");
  if (!res) return std::unexpected(res.error());
  if (res->status == 404) return LoadedTable{};  // no table yet
  if (!res->ok()) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the REST catalog returned HTTP " +
                                     std::to_string(res->status) + " loading the table: " +
                                     res->body});
  }
  auto loaded = parse_rest_load(res->body);
  if (!loaded) return std::unexpected(loaded.error());
  if (loaded->metadata) location_ = loaded->metadata->location;
  return loaded;
}

std::expected<void, Error> RestCatalog::ensure_table(const TableMetadata& initial) {
  auto existing = load();
  if (!existing) return std::unexpected(existing.error());
  if (existing->metadata) return {};

  // The create body carries the schema; the catalog assigns the location and the initial
  // metadata. Snapshots are NOT sent — a table is created empty and the first commit adds one.
  std::string fields;
  for (std::size_t i = 0; i < initial.fields.size(); ++i) {
    const auto& f = initial.fields[i];
    if (i > 0) fields += ",";
    fields += "{\"id\":" + std::to_string(f.id) + ",\"name\":\"" + format::escape(f.name) +
              "\",\"required\":" + (f.required ? "true" : "false") + ",\"type\":\"" +
              format::escape(f.type) + "\"}";
  }
  const std::string body =
      "{\"name\":\"" + format::escape(cfg_.table) +
      "\",\"schema\":{\"type\":\"struct\",\"schema-id\":0,\"fields\":[" + fields +
      "]},\"partition-spec\":{\"spec-id\":0,\"fields\":[]}"
      ",\"write-order\":{\"order-id\":0,\"fields\":[]},\"properties\":{}}";
  auto res = api("POST", "/v1/namespaces/" + cfg_.namespace_ + "/tables", body);
  if (!res) return std::unexpected(res.error());
  // 409 means somebody created it first, which is the outcome we wanted.
  if (res->ok() || res->status == 409) {
    // Re-load, because the CATALOG assigns the table's location and nothing local knows it
    // until it says so. Skipping this left `location_` empty and every data file was recorded
    // as `/data/x.parquet` — a bare path with no scheme. The files were written to the right
    // place; the manifests pointed nowhere, and Iceberg reported "Invalid S3 URI, cannot
    // determine scheme" only when a reader tried to open one.
    auto reloaded = load();
    if (!reloaded) return std::unexpected(reloaded.error());
    if (!reloaded->metadata || reloaded->metadata->location.empty()) {
      return std::unexpected(Error{
          ErrorClass::sink_connectivity,
          "the REST catalog created " + cfg_.namespace_ + "." + cfg_.table +
              " but reported no location for it, so there is nowhere to write data files. "
              "Refusing rather than recording paths with no scheme"});
    }
    return {};
  }
  return std::unexpected(Error{ErrorClass::sink_connectivity,
                               "the REST catalog returned HTTP " + std::to_string(res->status) +
                                   " creating the table: " + res->body});
}

std::expected<CommitOutcome, Error> RestCatalog::commit(const LoadedTable& base,
                                                        const TableMetadata& next) {
  const auto path = "/v1/namespaces/" + cfg_.namespace_ + "/tables/" + cfg_.table;
  auto res = api("POST", path, rest_commit_json(cfg_.namespace_, cfg_.table, base, next));
  if (!res) return std::unexpected(res.error());
  // 409 is the lost race: our asserted requirement no longer holds because somebody committed
  // in between. Not a failure — the caller re-reads and rebuilds.
  if (res->status == 409) return CommitOutcome::lost_race;
  if (!res->ok()) {
    return std::unexpected(Error{ErrorClass::sink_apply,
                                 "the REST catalog returned HTTP " +
                                     std::to_string(res->status) + " committing: " + res->body});
  }
  return CommitOutcome::committed;
}

std::expected<LoadedTable, Error> parse_rest_load(std::string_view body) {
  auto doc = format::parse(body);
  if (!doc) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the REST catalog's loadTable response is not valid JSON: " +
                                     doc.error().message});
  }
  LoadedTable out;
  if (const auto* loc = doc->find("metadata-location")) {
    if (const auto s = loc->as_string()) out.metadata_location = std::string(*s);
  }
  const auto* meta = doc->find("metadata");
  if (meta == nullptr) {
    return std::unexpected(Error{ErrorClass::sink_connectivity,
                                 "the REST catalog's loadTable response carried no metadata"});
  }
  // Read in place. Re-serialising through our own writer and re-parsing would silently drop
  // anything the writer does not model — and the catalog's metadata carries plenty we do not.
  auto parsed = parse_table_metadata(*meta);
  if (!parsed) return std::unexpected(parsed.error());
  out.metadata = std::move(*parsed);
  return out;
}

std::string rest_commit_json(std::string_view namespace_, std::string_view table,
                             const LoadedTable& base, const TableMetadata& next) {
  // The requirement is the entire safety argument. `assert-ref-snapshot-id` on `main` says "the
  // current snapshot is still the one I read"; if it is not, the catalog rejects with 409.
  // Omitting it would turn a compare-and-swap into a blind overwrite that silently discards
  // another writer's commit.
  std::string requirements;
  const bool had_snapshot = base.metadata && base.metadata->current_snapshot_id != -1;
  if (!base.metadata) {
    requirements = "{\"type\":\"assert-create\"}";
  } else if (had_snapshot) {
    requirements = "{\"type\":\"assert-ref-snapshot-id\",\"ref\":\"main\",\"snapshot-id\":" +
                   std::to_string(base.metadata->current_snapshot_id) + "}";
  } else {
    // The table exists with no snapshot yet, so assert exactly that: a null snapshot id.
    requirements = "{\"type\":\"assert-ref-snapshot-id\",\"ref\":\"main\",\"snapshot-id\":null}";
  }

  // The new snapshot, then the ref move. Both in one request, which is what makes them atomic.
  const auto& snap = next.snapshots.back();
  std::string summary = "\"operation\":\"overwrite\"";
  for (const auto& [k, v] : snap.summary) {
    summary += ",\"" + format::escape(k) + "\":\"" + format::escape(v) + "\"";
  }
  std::string out = "{\"identifier\":{\"namespace\":[\"" + format::escape(namespace_) +
                    "\"],\"name\":\"" + format::escape(table) + "\"}";
  out += ",\"requirements\":[" + requirements + "]";
  out += ",\"updates\":[";
  out += "{\"action\":\"add-snapshot\",\"snapshot\":{\"snapshot-id\":" +
         std::to_string(snap.snapshot_id);
  if (snap.parent_snapshot_id != 0) {
    out += ",\"parent-snapshot-id\":" + std::to_string(snap.parent_snapshot_id);
  }
  out += ",\"sequence-number\":" + std::to_string(snap.sequence_number);
  out += ",\"timestamp-ms\":" + std::to_string(snap.timestamp_ms);
  out += ",\"manifest-list\":\"" + format::escape(snap.manifest_list) + "\"";
  out += ",\"schema-id\":" + std::to_string(snap.schema_id);
  out += ",\"summary\":{" + summary + "}}}";
  out += ",{\"action\":\"set-snapshot-ref\",\"ref-name\":\"main\",\"type\":\"branch\""
         ",\"snapshot-id\":" + std::to_string(snap.snapshot_id) + "}";
  out += "]}";
  return out;
}

std::string object_key_for(std::string_view uri) {
  std::string key(uri);
  for (const char* scheme : {"s3://", "s3a://", "file://"}) {
    const std::string p = scheme;
    if (key.rfind(p, 0) == 0) {
      key = key.substr(p.size());
      const auto slash = key.find('/');
      key = slash == std::string::npos ? std::string() : key.substr(slash + 1);
      break;
    }
  }
  return key;
}

std::expected<std::vector<ManifestMeta>, Error> read_manifest_list(sink::S3Client& files,
                                                                   const SinkIceberg& cfg,
                                                                   std::string_view uri) {
  // Recorded as a full URI, fetched by key.
  const std::string key = object_key_for(uri);
  (void)cfg;
  auto body = files.get_object(key);
  if (!body) return std::unexpected(body.error());
  if (!*body) {
    return std::unexpected(Error{
        ErrorClass::sink_apply,
        "the current snapshot's manifest list is missing at " + std::string(uri) +
            ". Committing without it would drop every manifest it names, so the table's "
            "entire history would disappear from the next snapshot"});
  }

  auto fields = manifest_file_fields();
  auto records = format::AvroReader::read(**body, fields);
  if (!records) return std::unexpected(records.error());

  std::vector<ManifestMeta> out;
  const auto num = [](const std::optional<std::string>& v) -> std::int64_t {
    return v ? std::strtoll(v->c_str(), nullptr, 10) : 0;
  };
  for (const auto& r : *records) {
    if (r.size() < fields.size()) continue;
    ManifestMeta m;
    m.path = r[0].value_or("");
    m.length = num(r[1]);
    m.partition_spec_id = static_cast<std::int32_t>(num(r[2]));
    m.content = static_cast<std::int32_t>(num(r[3]));
    m.sequence_number = num(r[4]);
    m.min_sequence_number = num(r[5]);
    m.added_snapshot_id = num(r[6]);
    m.added_files_count = static_cast<std::int32_t>(num(r[7]));
    m.existing_files_count = static_cast<std::int32_t>(num(r[8]));
    m.deleted_files_count = static_cast<std::int32_t>(num(r[9]));
    m.added_rows_count = num(r[10]);
    m.existing_rows_count = num(r[11]);
    m.deleted_rows_count = num(r[12]);
    out.push_back(std::move(m));
  }
  return out;
}

}  // namespace lb::iceberg
