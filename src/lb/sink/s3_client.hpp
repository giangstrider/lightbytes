#pragma once

#include <cstdint>
#include <expected>
#include <optional>
#include <string>
#include <string_view>

#include "lb/error.hpp"
#include "lb/net/http.hpp"
#include "lb/sink/sigv4.hpp"

namespace lb::sink {

struct S3Config {
  std::string bucket;
  std::string region = "us-east-1";
  // Empty means real S3. Set to reach an S3-compatible service — MinIO for the
  // rig, or GCS's XML interoperability endpoint.
  std::string endpoint;
  // Path-style puts the bucket in the path instead of the hostname. Required by
  // MinIO and by anything reached through a bare host or IP, since
  // `bucket.127.0.0.1` does not resolve. Defaulted by `open()` from whether an
  // endpoint was given, and overridable.
  std::optional<bool> path_style;
  SigV4Credentials creds;
};

// S3 REST client: sign, send, and turn a failure into an Error worth reading.
//
// Only the three verbs the object-store sink needs. No multipart, no presigned
// URLs, no listing — a single PUT covers 5 GB and the sink's files land far below
// that, so the surface stays small enough to reason about.
//
// Every request here is idempotent by construction: a PUT goes to a deterministic
// key with deterministic content, and GET and DELETE are idempotent by
// definition. That is what makes `send_with_retry` safe to use — a retry after a
// response we never saw cannot do damage.
class S3Client {
 public:
  static std::expected<S3Client, Error> open(S3Config cfg);

  std::expected<void, Error> put_object(std::string_view key, std::string_view body);

  // PUT that succeeds only if the object does not already exist, via `If-None-Match: *`.
  //
  // This is a real compare-and-swap on an object store, and it is what makes a
  // filesystem-style Iceberg catalog safe: two writers racing to create the same versioned
  // metadata file, exactly one wins, and the loser is told so rather than silently
  // overwriting. Before S3 added conditional writes there was no way to do this without an
  // external catalog, which is why the folklore says filesystem catalogs are unsafe on S3.
  //
  // Returns `false` (not an error) when the object already existed — losing the race is a
  // normal, expected outcome that the caller retries from a re-read, not a failure.
  //
  // Supported by S3 since 2024 and by MinIO. A store that ignores the header would silently
  // overwrite, so `conditional_put_supported()` probes it rather than assuming.
  std::expected<bool, Error> put_object_if_absent(std::string_view key, std::string_view body);

  // Probes whether the endpoint honours `If-None-Match: *`, by writing a marker twice. A store
  // that accepts the second write does not support it, and a catalog relying on the CAS must
  // refuse to start rather than corrupt a table later.
  std::expected<bool, Error> conditional_put_supported(std::string_view probe_key);

  // nullopt means the object is absent, which is a normal answer (no progress
  // recorded yet) rather than a failure.
  std::expected<std::optional<std::string>, Error> get_object(std::string_view key);

  std::expected<void, Error> delete_object(std::string_view key);

  const S3Config& config() const { return cfg_; }

 private:
  explicit S3Client(S3Config cfg) : cfg_(std::move(cfg)) {}

  struct Signed {
    std::string url;
    std::vector<std::string> headers;
  };
  // Builds the URL and the complete header list, signing exactly the headers it
  // returns. One function owns both halves on purpose: when the signature is
  // computed in one place and the headers assembled in another, a header can be
  // signed but not sent — or sent but not signed — and the server reports only
  // "signature mismatch". `x-amz-security-token` is precisely that trap.
  Signed sign(std::string_view method, std::string_view key, std::string_view body,
              std::string_view now_utc) const;
  // Shared by put_object and put_object_if_absent. `extra` headers are added AFTER signing,
  // which is only safe for headers outside the signed set — `If-None-Match` is one, and
  // anything `x-amz-*` is emphatically not.
  std::expected<net::HttpResponse, Error> put_with(std::string_view key, std::string_view body,
                                                   const std::vector<std::string>& extra,
                                                   bool retry);

  S3Config cfg_;
  net::HttpClient http_;
};

// --- pure helpers, exposed for testing ---

// Percent-encodes an object key for a URI path: unreserved characters pass
// through, '/' stays a separator, everything else is escaped. AWS requires
// uppercase hex, and requires the canonical URI to match the request line
// byte-for-byte.
std::string uri_encode_key(std::string_view key);

// Host header for a request, which decides the addressing style.
std::string s3_host(const S3Config& cfg);

// Path used both in the request line and as the canonical URI for signing.
std::string s3_canonical_uri(const S3Config& cfg, std::string_view key);

// Full request URL.
std::string s3_url(const S3Config& cfg, std::string_view key);

// Pulls one element's text out of an S3 error document. S3's error and multipart
// responses are XML, and this is the only XML this project has to read — a real
// parser would be a dependency for three fields.
std::optional<std::string> xml_text(std::string_view body, std::string_view tag);

// "YYYYMMDDTHHMMSSZ" for the current time, the only format SigV4 accepts.
std::string amz_now();

}  // namespace lb::sink
