#pragma once

#include <cstdint>
#include <expected>
#include <string>
#include <string_view>

#include "lb/error.hpp"

namespace lb::sink {

// RS256 signing, extracted from the Snowflake authenticator because BigQuery needs the
// same primitive with a completely different claim set.
//
// The split is deliberately at the *primitive*, not at "a JWT": Snowflake's issuer is
// `ACCOUNT.USER.SHA256:fp` and its token is presented directly, while GCP's is a service
// account email with a `scope` claim and the token is exchanged for an OAuth access token.
// Sharing a "build me a JWT" helper would have meant a parameter for every difference;
// sharing the signer means each caller states its own claims and nothing is implied.
class RsaSigner {
 public:
  // `private_key_pem` is PEM text (PKCS#8, optionally encrypted).
  static std::expected<RsaSigner, Error> from_pem(const std::string& private_key_pem,
                                                 const std::string& passphrase = {});
  static std::expected<RsaSigner, Error> from_file(const std::string& path,
                                                   const std::string& passphrase = {});

  RsaSigner(RsaSigner&&) noexcept;
  RsaSigner& operator=(RsaSigner&&) noexcept;
  RsaSigner(const RsaSigner&) = delete;
  RsaSigner& operator=(const RsaSigner&) = delete;
  ~RsaSigner();

  // "SHA256:<base64>" over the DER SubjectPublicKeyInfo — what Snowflake stores as
  // `rsa_public_key_fp`. Meaningless to GCP, but it costs nothing and is the only way to
  // check a key was registered correctly.
  const std::string& public_key_fingerprint() const { return fingerprint_; }

  // Raw RSA-SHA256 signature bytes over `data`. Not base64'd: the caller decides the
  // encoding, because JWT wants base64url and other uses want something else.
  std::expected<std::string, Error> sign_raw(std::string_view data) const;

  // `base64url(header) + "." + base64url(claims) + "." + base64url(signature)`. Both
  // arguments are complete JSON objects, written by the caller — there is no claim-set
  // abstraction here on purpose.
  std::expected<std::string, Error> sign_jwt(std::string_view header_json,
                                             std::string_view claims_json) const;

  bool valid() const { return key_ != nullptr; }

 private:
  RsaSigner() = default;
  void* key_ = nullptr;  // EVP_PKEY*
  std::string fingerprint_;
};

// base64url without padding, as JWT requires.
std::string base64url_encode(std::string_view data);
std::string base64_encode(std::string_view data);

}  // namespace lb::sink
