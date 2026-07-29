#pragma once

#include <chrono>
#include <cstdint>
#include <expected>
#include <memory>
#include <optional>
#include <string>

#include "lb/error.hpp"
#include "lb/net/http.hpp"
#include "lb/sink/jwt.hpp"

namespace lb::sink {

// Google service-account authentication: sign a JWT locally, exchange it for an OAuth
// access token, cache the token until shortly before it expires.
//
// Two things about this are worth stating because they are easy to get subtly wrong.
//
// **The JWT is not the credential.** Unlike Snowflake, where the signed token is presented
// directly, Google's flow is `urn:ietf:params:oauth:grant-type:jwt-bearer`: the JWT's `aud`
// is the token endpoint, and what comes back is a bearer token with its own lifetime. A
// sink that sent the JWT as a bearer token would get 401s that look like a key problem.
//
// **The cache must expire early, not on time.** A token that is valid for one more second
// when the request is composed is invalid by the time a large upload finishes. The refresh
// margin is therefore generous, and it is subtracted from the *server's* reported
// `expires_in` rather than from our own clock arithmetic.
class GcpTokenSource {
 public:
  // From the fields of a service-account JSON key. Parsed by the caller, because the file
  // is the operator's and reading it here would mean two ways to supply credentials.
  static std::expected<GcpTokenSource, Error> create(std::string client_email,
                                                     const std::string& private_key_pem,
                                                     std::string scope,
                                                     std::string token_uri = {});

  // Reads and parses a service-account JSON key file.
  static std::expected<GcpTokenSource, Error> from_key_file(const std::string& path,
                                                            std::string scope);

  GcpTokenSource(GcpTokenSource&&) noexcept = default;
  GcpTokenSource& operator=(GcpTokenSource&&) noexcept = default;
  GcpTokenSource(const GcpTokenSource&) = delete;
  GcpTokenSource& operator=(const GcpTokenSource&) = delete;

  // A valid bearer token, refreshing if the cached one is near expiry. `now` is injected so
  // the caching logic is testable without waiting an hour.
  std::expected<std::string, Error> access_token(net::HttpClient& http,
                                                std::int64_t now_unix);

  // The assertion that gets exchanged. Exposed because it is the one part of this flow that
  // can be verified without an account: pyjwt validates the signature and the claims.
  std::expected<std::string, Error> signed_assertion(std::int64_t now_unix,
                                                     std::int64_t lifetime_seconds = 3600) const;

  const std::string& client_email() const { return client_email_; }
  const std::string& token_uri() const { return token_uri_; }
  // Whether a cached token would be reused at `now`. For tests and for `describe()`.
  bool has_fresh_token(std::int64_t now_unix) const;

 private:
  GcpTokenSource() = default;

  std::optional<RsaSigner> signer_;
  std::string client_email_;
  std::string scope_;
  std::string token_uri_ = "https://oauth2.googleapis.com/token";
  std::string cached_token_;
  std::int64_t cached_until_ = 0;  // unix seconds, already reduced by the refresh margin
};

// Subtracted from the server's `expires_in`. A minute is generous on purpose: the
// alternative failure is a 401 in the middle of a load job, which reads as a permissions
// problem rather than an expiry.
constexpr std::int64_t kTokenRefreshMarginSeconds = 60;

// Pulls `client_email` and `private_key` out of a service-account JSON key. Separated so it
// can be tested against a synthetic key without touching the filesystem.
struct ServiceAccountKey {
  std::string client_email;
  std::string private_key_pem;
  std::string token_uri;
  std::string project_id;
};
std::expected<ServiceAccountKey, Error> parse_service_account_key(std::string_view json);

}  // namespace lb::sink
