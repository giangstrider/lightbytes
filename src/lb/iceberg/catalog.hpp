#pragma once

#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>

#include "lb/config.hpp"
#include "lb/error.hpp"
#include "lb/iceberg/metadata.hpp"
#include "lb/net/http.hpp"
#include "lb/sink/s3_client.hpp"

namespace lb::iceberg {

// The commit seam.
//
// An Iceberg commit is one atomic pointer swap: everything else — data files, manifests,
// manifest lists, even the new metadata JSON — is written first and is inert until the pointer
// moves. That single atomic step is the whole correctness argument, and it is the ONLY place
// where the two catalog styles differ. Hence an interface with exactly one interesting method.
//
// It also restores invariant 2 for this sink. The watermark rides in the snapshot summary
// inside the metadata being committed, so data and progress advance in the same atomic step —
// something the plain object-store sink cannot do and replaces with a reader contract.
//
// The commit is compare-and-swap, not blind write, because a second writer may have committed
// since we read. `commit` therefore takes the metadata we based our work on and refuses if that
// is no longer current. A refusal is not an error: the caller re-reads and rebuilds, which is
// how Iceberg's optimistic concurrency is meant to work.
struct LoadedTable {
  // Absent means the table does not exist yet.
  std::optional<TableMetadata> metadata;
  // Where the metadata was read from. The CAS is against this.
  std::string metadata_location;
  // The filesystem catalog derives the next version from this; REST ignores it.
  std::int32_t version = 0;
};

enum class CommitOutcome {
  committed,
  // Somebody else committed first. Re-read and try again — not a failure.
  lost_race,
};

class IcebergCatalog {
 public:
  virtual ~IcebergCatalog() = default;

  // Creates the table if absent. Idempotent: an existing table is left exactly as it is,
  // because a "create" that quietly reset a table's snapshots would destroy history.
  virtual std::expected<void, Error> ensure_table(const TableMetadata& initial) = 0;

  virtual std::expected<LoadedTable, Error> load() = 0;

  // The atomic step. `base` is what `load()` returned; the commit succeeds only if that is
  // still current.
  virtual std::expected<CommitOutcome, Error> commit(const LoadedTable& base,
                                                     const TableMetadata& next) = 0;

  // Where data and metadata files go, without a trailing slash.
  virtual std::string table_location() const = 0;

  virtual std::string describe() const = 0;
};

// --- filesystem-style, over S3 conditional writes --------------------------------
//
// Metadata lives at `<location>/metadata/vNNNNN.metadata.json`, and the CAS is
// `If-None-Match: *` on the NEXT version's key: two writers racing to create v00007 means
// exactly one wins and the other is told so.
//
// Finding the current version uses a hint object plus a forward probe, not a bucket listing.
// `metadata/version-hint.text` holds a number; the catalog GETs it and then probes v(N+1),
// v(N+2)... until one is absent. That is correct even when the hint is stale — a crash between
// the metadata create and the hint update leaves it behind, and the probe walks past it — and
// it avoids needing ListObjectsV2 at all, which keeps `S3Client` to three verbs. The usual cost
// is one GET plus one 404.
//
// This is what makes a filesystem catalog safe on S3, which it historically was not — there was
// no atomic create-if-absent, so the folklore (correctly) said to use a real catalog. S3 added
// conditional writes in 2024 and MinIO supports them. The constructor PROBES for it rather than
// assuming: a store that ignores the header would let two writers both believe they committed,
// and that corrupts the table silently and much later.
//
// The trade against a REST catalog: no external service, which is the whole point of this
// project — but also no cross-table transactions and less interoperability, since some engines
// expect a catalog they can query.
class FilesystemCatalog final : public IcebergCatalog {
 public:
  // `prefix` is the table's root within the bucket, e.g. "warehouse/db/orders".
  static std::expected<std::unique_ptr<FilesystemCatalog>, Error> open(sink::S3Client client,
                                                                      std::string prefix);

  std::expected<void, Error> ensure_table(const TableMetadata& initial) override;
  std::expected<LoadedTable, Error> load() override;
  std::expected<CommitOutcome, Error> commit(const LoadedTable& base,
                                             const TableMetadata& next) override;
  std::string table_location() const override;
  std::string describe() const override;

 private:
  FilesystemCatalog(sink::S3Client client, std::string prefix)
      : client_(std::move(client)), prefix_(std::move(prefix)) {}

  sink::S3Client client_;
  std::string prefix_;
};

// --- Iceberg REST catalog --------------------------------------------------------
//
// The catalog owns atomicity: a commit POSTs the requirements it is asserting (that the current
// snapshot is still what we read) alongside the updates, and the service either applies both or
// rejects. A 409 is the lost race.
//
// More interoperable — anything that speaks the REST spec can find the table — at the cost of
// running a service, which is the tension with this project's no-broker conviction. Offered
// because interoperability is often the reason to want Iceberg in the first place.
class RestCatalog final : public IcebergCatalog {
 public:
  struct Config {
    std::string uri;        // e.g. http://localhost:8181
    std::string warehouse;  // optional warehouse hint
    std::string namespace_;
    std::string table;
    std::string token;      // optional bearer
  };

  static std::expected<std::unique_ptr<RestCatalog>, Error> open(Config cfg);

  std::expected<void, Error> ensure_table(const TableMetadata& initial) override;
  std::expected<LoadedTable, Error> load() override;
  std::expected<CommitOutcome, Error> commit(const LoadedTable& base,
                                             const TableMetadata& next) override;
  std::string table_location() const override;
  std::string describe() const override;

 private:
  explicit RestCatalog(Config cfg) : cfg_(std::move(cfg)) {}
  std::expected<net::HttpResponse, Error> api(const std::string& method, const std::string& path,
                                              const std::string& body);

  Config cfg_;
  net::HttpClient http_;
  std::string location_;
};

// --- pure helpers, exposed for testing -------------------------------------------

// Parses `version-hint.text`. A hint that is not a number is treated as absent rather than as
// an error: it is a cache, and the forward probe finds the truth regardless.
std::int32_t parse_version_hint(std::string_view body);

// The REST commit body: the requirements being asserted plus the updates. Pure, because the
// requirements are the entire safety argument and asserting the wrong one turns a
// compare-and-swap into a blind overwrite.
std::string rest_commit_json(std::string_view namespace_, std::string_view table,
                             const LoadedTable& base, const TableMetadata& next);

// Parses a REST `loadTable` response into the bits the sink needs.
std::expected<LoadedTable, Error> parse_rest_load(std::string_view body);

// Reads a manifest list back, so a new snapshot can carry forward every manifest that is still
// live. A snapshot lists ALL live manifests, not only its own — omitting the earlier ones is the
// mistake that makes a table appear to lose every previous row on the second commit, which is
// why this reader exists at all.
// The object key for a full URI recorded in table metadata. Stripping the scheme and bucket is
// what makes a table written by another engine — which may spell the same bucket a different way —
// still readable. Shared rather than duplicated: two copies would diverge on the one input that
// matters, a path containing the bucket name twice.
std::string object_key_for(std::string_view uri);

std::expected<std::vector<ManifestMeta>, Error> read_manifest_list(sink::S3Client& files,
                                                                   const SinkIceberg& cfg,
                                                                   std::string_view uri);

}  // namespace lb::iceberg
